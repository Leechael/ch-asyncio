import asyncio
import logging
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from datetime import timezone as dt_timezone
from typing import cast
from unittest.mock import AsyncMock, Mock, patch

import pytest

from asynch.errors import (
    ErrorCode,
    NetworkError,
    ProgrammingError,
    ServerException,
    SocketTimeoutError,
    UnexpectedPacketFromServerError,
)
from asynch.proto import constants
from asynch.proto.block import RowOrientedBlock
from asynch.proto.connection import (
    METRICS_ENV,
    SUBSTITUTE_PARAMS_STYLE_ENV,
    TYPED_DATETIME_ENV,
    Packet,
    _insert_returning_query,
    has_data_section,
)
from asynch.proto.connection import (
    Connection as ProtoConnection,
)
from asynch.proto.cs import ServerInfo
from asynch.proto.protocol import ClientPacket, ServerPacket
from asynch.proto.result import ClientTimings, QueryInfo
from asynch.proto.streams.buffered import BufferedWriter, ReaderMetrics


@pytest.fixture()
async def proto_conn(config) -> AsyncIterator[ProtoConnection]:
    _conn = ProtoConnection(
        user=config.user,
        password=config.password,
        host=config.host,
        port=config.port,
        database=config.database,
        settings=config.settings,
    )
    await _conn.connect()
    yield _conn
    await _conn.disconnect()


@pytest.mark.asyncio
async def test_connect(proto_conn: ProtoConnection):
    assert proto_conn.connected

    server_info = cast(ServerInfo, proto_conn.server_info)
    assert server_info.name == "ClickHouse"
    assert server_info.timezone == "UTC"
    assert re.match(r"\w+", server_info.display_name)
    assert isinstance(server_info.version_patch, int)


@pytest.mark.asyncio
async def test_ping(proto_conn: ProtoConnection):
    await proto_conn.connect()
    assert await proto_conn.ping() is True


@pytest.mark.asyncio
async def test_ping_processing_with_invalid_package_size(proto_conn: ProtoConnection):
    with patch.object(
        proto_conn.reader, "_read_one", side_effect=IndexError("Empty bytes array")
    ) as mock:
        result = await proto_conn.ping()
        mock.assert_called_once()
        assert result is False


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
async def test_ping_skips_socket_for_executing_query_inv_s6(caplog):
    caplog.set_level(logging.DEBUG, logger="asynch.proto.connection")
    conn = ProtoConnection()
    conn.connected = True
    conn.is_query_executing = True
    conn.writer = Mock()
    conn.writer.write_varint = AsyncMock()
    conn.writer.flush = AsyncMock()
    conn.reader = Mock(reader=Mock(at_eof=Mock(return_value=False)))
    conn.reader.read_varint = AsyncMock(return_value=ServerPacket.PONG)

    assert await conn.ping() is False
    conn.writer.write_varint.assert_not_awaited()
    assert "query is executing" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exception",
    [
        pytest.param(ConnectionError("Any connection error"), id="any ConnectionError"),
        pytest.param(OSError("Any OS error"), id="any OSError"),
        pytest.param(
            RuntimeError(
                "RuntimeError: TCPTransport closed=True: localhost"
            ),  # Check parsing exc message
            id="RuntimeError with TCPTransport closed",
        ),
    ],
)
async def test_ping_catch_connection_error(proto_conn: ProtoConnection, exception: Exception):
    with patch.object(proto_conn.reader, "read_varint", side_effect=exception) as mock:
        result = await proto_conn.ping()
        mock.assert_called_once()
        assert result is False


@pytest.mark.asyncio
async def test_ping_raise_other_runtime_errors(proto_conn: ProtoConnection):
    with patch.object(
        proto_conn.reader, "read_varint", side_effect=RuntimeError("Any exception")
    ) as mock:
        with pytest.raises(RuntimeError, match="Any exception"):
            await proto_conn.ping()
        mock.assert_called_once()


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (OSError("network unavailable"), NetworkError),
        (asyncio.TimeoutError("connect timed out"), SocketTimeoutError),
    ],
)
async def test_connect_remaps_network_errors_inv_e1(error, expected):
    conn = ProtoConnection()
    conn._init_connection = AsyncMock(side_effect=error)

    with pytest.raises(expected) as exc_info:
        await conn.connect()

    assert exc_info.value.__cause__ is error


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (OSError("network unavailable"), NetworkError),
        (asyncio.TimeoutError("read timed out"), SocketTimeoutError),
    ],
)
async def test_receive_packet_remaps_network_errors_inv_e1(error, expected):
    conn = ProtoConnection()
    conn._receive_packet_impl = AsyncMock(side_effect=error)
    conn.disconnect = AsyncMock()
    conn.terminate = Mock()

    with pytest.raises(expected) as exc_info:
        await conn._receive_packet()

    assert exc_info.value.__cause__ is error
    if isinstance(error, asyncio.TimeoutError):
        conn.terminate.assert_called_once()
        conn.disconnect.assert_not_awaited()
    else:
        conn.disconnect.assert_awaited_once()
        conn.terminate.assert_not_called()


def _query_cancel_connection():
    conn = ProtoConnection()
    conn.connected = True
    conn._loop = asyncio.get_running_loop()
    conn.ping = AsyncMock(return_value=True)
    conn.send_query = AsyncMock()
    conn.send_external_tables = AsyncMock()
    conn.reader = Mock(read_varint=AsyncMock(return_value=ServerPacket.END_OF_STREAM))
    conn.writer = Mock(write_varint=AsyncMock(), flush=AsyncMock())
    return conn


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize("native_insert", [False, True])
async def test_cancel_only_after_outgoing_query_frames(native_insert):
    conn = _query_cancel_connection()
    stages = asyncio.Queue()

    def paused(stage, result=None):
        async def pause(*args, **kwargs):
            release = asyncio.Event()
            stages.put_nowait((stage, release))
            await release.wait()
            return result

        return pause

    conn.send_query.side_effect = paused("query header")
    conn.send_external_tables.side_effect = paused("external tables")
    blocked = ["query header", "external tables"]
    if native_insert:
        conn.receive_sample_block = AsyncMock(
            side_effect=paused("sample block", RowOrientedBlock([("x", "UInt8")]))
        )
        conn.send_data = AsyncMock(side_effect=paused("insert data", 1))
        receive_end = conn.receive_end_of_insert_query

        async def finish_insert():
            await paused("insert completion")()
            await receive_end()

        conn.receive_end_of_insert_query = finish_insert
        blocked.extend(["sample block", "insert data"])
        task = asyncio.create_task(conn.execute("INSERT INTO t VALUES", [(1,)]))
    else:
        task = asyncio.create_task(conn.execute_with_progress("SELECT 1"))

    try:
        for stage in blocked:
            actual, release = await asyncio.wait_for(stages.get(), timeout=2)
            assert actual == stage
            assert conn.is_query_executing
            assert await conn.cancel() is False
            conn.writer.write_varint.assert_not_awaited()
            release.set()

        if native_insert:
            actual, release = await asyncio.wait_for(stages.get(), timeout=2)
            assert actual == "insert completion"
            assert await conn.cancel() is True
            release.set()
            assert await asyncio.wait_for(task, timeout=2) == 1
        else:
            result = await asyncio.wait_for(task, timeout=2)
            assert await conn.cancel() is True
            conn.reader.read_varint.assert_not_awaited()
            assert await result.get_result() == []

        conn.writer.write_varint.assert_awaited_once_with(ClientPacket.CANCEL)
        assert await conn.cancel() is False
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure, expected",
    [
        (None, None),
        (OSError("write failed"), NetworkError),
        (asyncio.CancelledError(), asyncio.CancelledError),
    ],
)
async def test_cancel_send_cannot_overlap_a_later_query(failure, expected):
    conn = _query_cancel_connection()
    sending = asyncio.Event()
    release = asyncio.Event()

    async def drain():
        sending.set()
        await release.wait()
        if failure is not None:
            raise failure

    transport = Mock(drain=drain)
    conn.writer = BufferedWriter(transport)
    result = await conn.execute_with_progress("SELECT 1")
    cancel = asyncio.create_task(conn.cancel())
    followup = None
    try:
        await asyncio.wait_for(sending.wait(), timeout=2)
        transport.write.assert_called_once_with(bytes([ClientPacket.CANCEL]))
        assert await result.get_result() == []
        assert not conn.is_query_executing
        assert await conn.cancel() is False

        if failure is None:
            followup = asyncio.create_task(conn.execute("SELECT 2"))
            await asyncio.sleep(0)
            conn.send_query.assert_awaited_once()
            release.set()
            assert await asyncio.wait_for(cancel, timeout=2) is True
            assert await asyncio.wait_for(followup, timeout=2) == []
            assert conn.send_query.await_count == 2
            transport.transport.abort.assert_not_called()
        else:
            if isinstance(failure, asyncio.CancelledError):
                cancel.cancel()
            else:
                release.set()
            with pytest.raises(expected):
                await asyncio.wait_for(cancel, timeout=2)
            transport.transport.abort.assert_called_once()
            assert not conn.connected
            assert await conn.cancel() is False
    finally:
        for task in (cancel, followup):
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
async def test_cancel_returns_false_without_writer_or_on_foreign_loop():
    conn = _query_cancel_connection()
    conn.is_query_executing = True
    conn._allow_query_cancel()
    writer = conn.writer

    conn.writer = None
    assert await conn.cancel() is False
    writer.write_varint.assert_not_awaited()

    conn.writer = writer
    foreign_loop = asyncio.new_event_loop()
    try:
        conn._loop = foreign_loop
        assert await conn.cancel() is False
        foreign_loop.close()
        assert await conn.cancel() is False
    finally:
        if not foreign_loop.is_closed():
            foreign_loop.close()
    writer.write_varint.assert_not_awaited()


@pytest.mark.asyncio
async def test_execute(proto_conn: ProtoConnection):
    query = "SELECT 1"
    ret = await proto_conn.execute(query)
    assert ret == [(1,)]


@pytest.mark.asyncio
async def test_execute_with_args(proto_conn: ProtoConnection, monkeypatch):
    monkeypatch.setenv(SUBSTITUTE_PARAMS_STYLE_ENV, "format")

    query = "SELECT {val}"
    ret = await proto_conn.execute(query, args={"val": 2})
    assert ret == [(2,)]


@pytest.mark.asyncio
async def test_execute_with_pyformat_args(proto_conn: ProtoConnection, monkeypatch):
    monkeypatch.setenv(SUBSTITUTE_PARAMS_STYLE_ENV, "pyformat")

    query = "SELECT %(val)s"
    ret = await proto_conn.execute(query, args={"val": 2})
    assert ret == [(2,)]


@pytest.mark.asyncio
async def test_execute_with_missing_arg(proto_conn: ProtoConnection):
    query = "SELECT %(var)s"
    with pytest.raises(KeyError, match="'var'"):
        await proto_conn.execute(query, args={"foo": 1})


@pytest.mark.no_clickhouse
@pytest.mark.parametrize(
    ("environment", "expected"),
    [("1", True), ("true", True), ("ON", True), ("0", False)],
)
def test_metrics_environment_enablement(monkeypatch, environment, expected):
    monkeypatch.setenv(METRICS_ENV, environment)

    assert ProtoConnection().metrics_enabled is expected
    assert ProtoConnection(metrics=not expected).metrics_enabled is not expected


@pytest.mark.no_clickhouse
def test_buffer_size_preserves_existing_positional_arguments():
    conn = ProtoConnection(
        "user",
        "password",
        "host",
        9001,
        "database",
        "client",
        1,
        2,
        3,
        4,
        False,
        True,
    )

    assert conn.secure_socket is True
    assert conn.buffer_size == constants.BUFFER_SIZE


@pytest.mark.no_clickhouse
@pytest.mark.parametrize("buffer_size", [0, -1, True, "not-an-integer"])
def test_buffer_size_rejects_invalid_values(buffer_size):
    with pytest.raises(ValueError, match="buffer_size"):
        ProtoConnection(buffer_size=buffer_size)


@pytest.mark.no_clickhouse
def test_buffer_size_uses_environment_when_kwarg_is_omitted(monkeypatch):
    monkeypatch.setenv("ASYNCH_BUFFER_SIZE", "4096")

    assert ProtoConnection().buffer_size == 4096
    assert ProtoConnection(buffer_size=512).buffer_size == 512


@pytest.mark.no_clickhouse
@pytest.mark.parametrize("environment", ["0", "-1", "not-an-integer"])
def test_buffer_size_rejects_invalid_environment(monkeypatch, environment):
    monkeypatch.setenv("ASYNCH_BUFFER_SIZE", environment)

    with pytest.raises(ValueError, match="buffer_size"):
        ProtoConnection()


@pytest.mark.no_clickhouse
async def test_buffer_size_flows_to_all_connection_streams():
    conn = ProtoConnection(compression=True, buffer_size=256)
    conn.server_info = Mock(used_revision=0)
    stream_reader = asyncio.StreamReader()
    stream_writer = Mock()
    stream_writer.get_extra_info.return_value = None
    conn.send_hello = AsyncMock()
    conn.receive_hello = AsyncMock()

    with patch(
        "asynch.proto.connection.asyncio.open_connection",
        new=AsyncMock(return_value=(stream_reader, stream_writer)),
    ):
        await conn._init_connection("localhost", 9000)

    assert conn.reader.buffer_max_size == 256
    assert conn.writer.max_buffer_size == 256
    assert conn.block_reader.reader.buffer_max_size == 256
    assert conn.block_writer.writer.max_buffer_size == 256


@pytest.mark.no_clickhouse
async def test_receive_data_records_client_timings():
    conn = ProtoConnection(metrics=True)
    reader_metrics = ReaderMetrics()
    conn.reader = Mock(metrics=reader_metrics)
    conn.server_info = Mock(used_revision=constants.DBMS_MIN_REVISION_WITH_TEMPORARY_TABLES)
    block = RowOrientedBlock(
        columns_with_types=[("value", "UInt8")],
        data=[(1,), (2,)],
    )

    async def read_table_name():
        reader_metrics.network_wait += 0.1
        reader_metrics.bytes_read += 3
        return ""

    async def read_block():
        reader_metrics.network_wait += 0.1
        reader_metrics.bytes_read += 9
        return block

    conn.reader.read_str = AsyncMock(side_effect=read_table_name)
    conn.block_reader = Mock(read=AsyncMock(side_effect=read_block))
    conn.last_query = QueryInfo(conn.reader, client_timings=ClientTimings())

    assert await conn.receive_data() is block
    timings = conn.last_query.client_timings
    assert timings.network_wait > 0
    assert timings.blocks == 1
    assert timings.rows == 2
    assert timings.bytes_raw == 12
    assert timings.decode >= 0
    assert timings.max_block_decode == timings.decode


@pytest.mark.no_clickhouse
async def test_receive_packet_accounts_for_buffered_data_header():
    conn = ProtoConnection(metrics=True)
    reader_metrics = ReaderMetrics()
    conn.reader = Mock(metrics=reader_metrics)
    conn.server_info = Mock(used_revision=0)
    block = RowOrientedBlock(
        columns_with_types=[("value", "UInt8")],
        data=[(1,), (2,)],
    )

    async def read_packet_type():
        reader_metrics.network_wait += 0.1
        reader_metrics.bytes_read += 1
        return ServerPacket.DATA

    async def read_block():
        reader_metrics.network_wait += 0.1
        reader_metrics.bytes_read += 9
        return block

    conn.reader.read_varint = AsyncMock(side_effect=read_packet_type)
    conn.block_reader = Mock(read=AsyncMock(side_effect=read_block))
    conn.last_query = QueryInfo(conn.reader, client_timings=ClientTimings())

    packet = await conn._receive_packet_impl()

    assert packet.block is block
    assert conn.last_query.client_timings.bytes_raw == 10
    assert conn.last_query.client_timings.network_wait > 0


@pytest.mark.no_clickhouse
async def test_execute_client_timings_do_not_exceed_elapsed():
    conn = ProtoConnection(metrics=True)
    conn.reader = Mock()
    conn.force_connect = AsyncMock()
    conn.process_ordinary_query = AsyncMock(return_value=[])

    assert await conn.execute("SELECT 1") == []
    timings = conn.last_query.client_timings
    assert timings is not None
    assert timings.network_wait + timings.decode <= conn.last_query.elapsed


@pytest.mark.no_clickhouse
async def test_packet_generator_yields_to_the_event_loop_after_data_blocks():
    conn = ProtoConnection()
    packet = Packet()
    packet.type = ServerPacket.DATA
    conn.receive_packet = AsyncMock(side_effect=[packet, False])

    with patch("asynch.proto.connection.asyncio.sleep", new=AsyncMock()) as sleep:
        assert [item async for item in conn.packet_generator()] == [packet]

    sleep.assert_awaited_once_with(0)


@pytest.mark.no_clickhouse
async def test_first_data_packet_records_ttfb():
    conn = ProtoConnection(metrics=True)
    conn.reader = Mock(read_varint=AsyncMock(return_value=ServerPacket.DATA))
    conn.last_query = QueryInfo(conn.reader, client_timings=ClientTimings())
    conn._metrics_query_sent_at = 0.0
    block = RowOrientedBlock()
    conn.receive_data = AsyncMock(return_value=block)

    packet = await conn._receive_packet_impl()

    assert packet.block is block
    assert conn.last_query.client_timings.ttfb >= 0
    assert conn._metrics_query_sent_at is None


def test_substitute_params_supports_format_style(monkeypatch):
    monkeypatch.setenv(SUBSTITUTE_PARAMS_STYLE_ENV, "format")

    query = "SELECT {value}, {name}"
    params = {"value": 1, "name": "hello"}

    assert ProtoConnection.substitute_params(query, params) == "SELECT 1, 'hello'"


def test_substitute_params_supports_pyformat_style(monkeypatch):
    monkeypatch.delenv(SUBSTITUTE_PARAMS_STYLE_ENV, raising=False)

    query = "SELECT %(value)s, %(name)s"
    params = {"value": 1, "name": "hello"}

    assert ProtoConnection.substitute_params(query, params) == "SELECT 1, 'hello'"


def test_substitute_params_rejects_unknown_style(monkeypatch):
    monkeypatch.setenv(SUBSTITUTE_PARAMS_STYLE_ENV, "unknown")

    with pytest.raises(ValueError, match=SUBSTITUTE_PARAMS_STYLE_ENV):
        ProtoConnection.substitute_params("SELECT {value}", {"value": 1})


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "INSERT INTO test.test (a, b) VALUES (%(a)s, %(b)s)",
            "INSERT INTO test.test (a, b) VALUES",
        ),
        (
            "insert into test.test (a, b) values (:a, :b);",
            "insert into test.test (a, b) values",
        ),
        (
            "INSERT INTO test.test (a, b) VALUES (?, ?)",
            "INSERT INTO test.test (a, b) VALUES",
        ),
        (
            "INSERT INTO test.test (a, b) VALUES (1, %(b)s)",
            "INSERT INTO test.test (a, b) VALUES (1, %(b)s)",
        ),
    ],
)
def test_normalize_insert_query_for_data_strips_dbapi_placeholder_template(
    query,
    expected,
):
    assert ProtoConnection.normalize_insert_query_for_data(query) == expected


@pytest.mark.asyncio
async def test_process_insert_query_drains_packets_until_end_of_stream():
    proto_conn = ProtoConnection()
    sample_block = RowOrientedBlock(columns_with_types=[("value", "UInt8")])

    proto_conn.send_query = AsyncMock()
    proto_conn.send_external_tables = AsyncMock()
    proto_conn.receive_sample_block = AsyncMock(return_value=sample_block)
    proto_conn.send_data = AsyncMock(return_value=1)
    proto_conn.receive_packet = AsyncMock(side_effect=[True, True, False])

    result = await proto_conn.process_insert_query(
        "INSERT INTO test.test VALUES",
        [(1,)],
    )

    assert result == 1
    assert proto_conn.receive_packet.await_count == 3
    proto_conn.send_data.assert_awaited_once_with(
        sample_block, [(1,)], types_check=False, columnar=False
    )


@pytest.mark.asyncio
async def test_process_insert_query_sends_normalized_dbapi_placeholder_template():
    proto_conn = ProtoConnection()
    sample_block = RowOrientedBlock(columns_with_types=[("a", "UInt8"), ("b", "String")])

    proto_conn.send_query = AsyncMock()
    proto_conn.send_external_tables = AsyncMock()
    proto_conn.receive_sample_block = AsyncMock(return_value=sample_block)
    proto_conn.send_data = AsyncMock(return_value=1)
    proto_conn.receive_packet = AsyncMock(return_value=False)

    result = await proto_conn.process_insert_query(
        "INSERT INTO test.test (a, b) VALUES (%(a)s, %(b)s)",
        [{"a": 1, "b": "one"}],
    )

    assert result == 1
    proto_conn.send_query.assert_awaited_once_with(
        "INSERT INTO test.test (a, b) VALUES",
        query_id=None,
    )
    proto_conn.send_data.assert_awaited_once_with(
        sample_block,
        [{"a": 1, "b": "one"}],
        types_check=False,
        columnar=False,
    )


@pytest.mark.asyncio
async def test_process_insert_query_returns_after_end_of_stream():
    proto_conn = ProtoConnection()
    sample_block = RowOrientedBlock(columns_with_types=[("value", "UInt8")])

    proto_conn.send_query = AsyncMock()
    proto_conn.send_external_tables = AsyncMock()
    proto_conn.receive_sample_block = AsyncMock(return_value=sample_block)
    proto_conn.send_data = AsyncMock(return_value=1)
    proto_conn.receive_packet = AsyncMock(return_value=False)

    result = await proto_conn.process_insert_query(
        "INSERT INTO test.test VALUES",
        [(1,)],
    )

    assert result == 1
    proto_conn.receive_packet.assert_awaited_once()


@pytest.mark.asyncio
async def test_process_insert_query_propagates_server_exception_while_draining():
    proto_conn = ProtoConnection()
    sample_block = RowOrientedBlock(columns_with_types=[("value", "UInt8")])
    exception = RuntimeError("insert failed")

    proto_conn.send_query = AsyncMock()
    proto_conn.send_external_tables = AsyncMock()
    proto_conn.receive_sample_block = AsyncMock(return_value=sample_block)
    proto_conn.send_data = AsyncMock(return_value=1)
    proto_conn.receive_packet = AsyncMock(side_effect=[True, exception])

    with pytest.raises(RuntimeError, match="insert failed"):
        await proto_conn.process_insert_query(
            "INSERT INTO test.test VALUES",
            [(1,)],
        )

    assert proto_conn.receive_packet.await_count == 2


@pytest.mark.asyncio
async def test_process_insert_query_without_sample_block_does_not_send_data():
    proto_conn = ProtoConnection()

    proto_conn.send_query = AsyncMock()
    proto_conn.send_external_tables = AsyncMock()
    proto_conn.receive_sample_block = AsyncMock(return_value=None)
    proto_conn.send_data = AsyncMock()
    proto_conn.receive_packet = AsyncMock()

    result = await proto_conn.process_insert_query(
        "INSERT INTO test.test VALUES",
        [(1,)],
    )

    assert result is None
    proto_conn.send_data.assert_not_awaited()
    proto_conn.receive_packet.assert_not_awaited()


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
async def test_insert_returning_wire_order():
    conn = _query_cancel_connection()
    conn.server_info = ServerInfo("ClickHouse", 26, 11, 12, 54497, "UTC", "", 54497)
    conn.reader.read_str = AsyncMock(return_value="Asia/Tokyo")
    upload_started, result_read, terminator_sent = (asyncio.Event() for _ in range(3))
    sample = RowOrientedBlock([("input", "UInt8")])
    output = [("result", "UInt16")]
    packets = iter(
        [
            ServerPacket.DATA,
            ServerPacket.TIMEZONE_UPDATE,
            ServerPacket.DATA,
            ServerPacket.DATA,
            ServerPacket.TOTALS,
            ServerPacket.DATA,
            ServerPacket.END_OF_STREAM,
        ]
    )
    blocks = iter(
        [
            sample,
            RowOrientedBlock(output),
            RowOrientedBlock(output, [(4,)]),
            RowOrientedBlock(output, [(99,)]),
            RowOrientedBlock(),
        ]
    )

    async def read_packet_type():
        packet_type = next(packets)
        if conn.receive_data.await_count == 2:
            await upload_started.wait()
        if packet_type == ServerPacket.END_OF_STREAM:
            await terminator_sent.wait()
        return packet_type

    async def read_data(**kwargs):
        block = next(blocks)
        if block.num_rows and block.get_rows() == [(4,)]:
            result_read.set()
        return block

    async def send_block(block):
        if block.num_rows:
            assert conn.server_info.session_timezone == "Asia/Tokyo"
            assert block.columns_with_types == sample.columns_with_types
            assert await conn.cancel() is False
            upload_started.set()
            await result_read.wait()
        else:
            terminator_sent.set()

    conn.reader.read_varint = read_packet_type
    conn.receive_data = AsyncMock(side_effect=read_data)
    conn.send_block = AsyncMock(side_effect=send_block)
    result = await asyncio.wait_for(
        conn.execute(
            "/* returning VALUES */ INSERT INTO `values` (input) "
            "RETURNING (SELECT input + 1 AS result) VALUES (%(input)s)",
            [(3,)],
            with_column_types=True,
        ),
        timeout=2,
    )
    assert result == ([(4,)], output)
    assert conn.send_block.await_count == 2
    assert conn.send_query.await_args.args[0].endswith("VALUES")
    assert not conn.is_query_executing
    assert await conn.cancel() is False


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize("eos_during_drain", [False, True])
async def test_insert_returning_cancel_registration_at_end_of_upload(eos_during_drain):
    conn = _query_cancel_connection()
    conn.server_info = ServerInfo("ClickHouse", 26, 11, 12, 54497, "UTC", "", 54497)
    conn.reader.read_str = AsyncMock(return_value="")
    final_send, release_flush, send_eos, read_eos, cancel_armed = (
        asyncio.Event() for _ in range(5)
    )
    owner = object()
    arm_cancel = conn._allow_query_cancel

    def allow_cancel(query_owner):
        arm_cancel(query_owner)
        cancel_armed.set()

    conn._allow_query_cancel = Mock(side_effect=allow_cancel)
    columns = [("x", "UInt8")]
    conn.receive_data = AsyncMock(
        side_effect=[RowOrientedBlock(columns), RowOrientedBlock(columns)]
    )
    packets = iter(
        [
            ServerPacket.DATA,
            ServerPacket.TIMEZONE_UPDATE,
            ServerPacket.DATA,
            ServerPacket.END_OF_STREAM,
        ]
    )

    async def read_type():
        packet_type = next(packets)
        if packet_type == ServerPacket.END_OF_STREAM:
            await send_eos.wait()
        return packet_type

    receive = conn._receive_packet

    async def read(**kwargs):
        packet = await receive(**kwargs)
        if packet.type == ServerPacket.END_OF_STREAM:
            read_eos.set()
        return packet

    async def send(block):
        if not block.num_rows:
            final_send.set()
            await release_flush.wait()

    conn.reader.read_varint = read_type
    conn._receive_packet = read
    conn.send_block = AsyncMock(side_effect=send)
    task = asyncio.create_task(
        conn.execute(
            "INSERT INTO t RETURNING (SELECT x) VALUES",
            [(1,)],
            with_column_types=True,
            _query_owner=owner,
        )
    )
    try:
        await asyncio.wait_for(final_send.wait(), timeout=2)
        assert await conn.cancel(query_owner=owner) is False
        if eos_during_drain:
            send_eos.set()
            await asyncio.wait_for(read_eos.wait(), timeout=2)
            assert conn.is_query_executing
            assert not task.done()
            assert await conn.cancel(query_owner=owner) is False
            release_flush.set()
        else:
            release_flush.set()
            await asyncio.wait_for(cancel_armed.wait(), timeout=2)
            assert await conn.cancel(query_owner=object()) is False
            assert await conn.cancel(query_owner=owner) is True
            assert await conn.cancel(query_owner=owner) is False
            send_eos.set()
        assert await asyncio.wait_for(task, timeout=2) == ([], columns)
        assert conn.connected
        assert not conn.is_query_executing
        assert await conn.cancel(query_owner=owner) is False
        assert conn._allow_query_cancel.call_count == (0 if eos_during_drain else 1)
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_after_upload", [False, True])
async def test_insert_returning_read_deadline_starts_after_flush(monkeypatch, timeout_after_upload):
    conn = _query_cancel_connection()
    conn.server_info = ServerInfo("ClickHouse", 26, 11, 12, 54497, "UTC", "", 54497)
    conn.reader.read_str = AsyncMock(return_value="")
    columns = [("x", "UInt8")]
    packet_started, release_packet, release_upload, upload_flushed, deadline_started = (
        asyncio.Event() for _ in range(5)
    )
    packets = iter(
        [
            ServerPacket.DATA,
            ServerPacket.TIMEZONE_UPDATE,
            ServerPacket.DATA,
            ServerPacket.END_OF_STREAM,
        ]
    )
    num_blocks = chunks_written = 0
    upload_progress = asyncio.Event()

    async def read_type():
        return next(packets)

    async def read_data(**kwargs):
        nonlocal num_blocks
        num_blocks += 1
        if num_blocks > 1:
            # The output packet ID is already read. Its body stays pending across the transition.
            packet_started.set()
            await release_packet.wait()
        return RowOrientedBlock(columns)

    async def send(block):
        nonlocal chunks_written
        if block.num_rows:
            if chunks_written == 1:
                upload_progress.set()
                await release_upload.wait()
            chunks_written += 1
        else:
            upload_flushed.set()

    wait_for = asyncio.wait_for
    receive_calls = 0

    async def track_deadline(awaitable, timeout):
        nonlocal receive_calls
        receive_calls += 1
        if receive_calls > 2:
            assert upload_flushed.is_set()
            deadline_started.set()
            if timeout_after_upload:
                return await wait_for(awaitable, timeout=0)
        return await wait_for(awaitable, timeout=timeout)

    monkeypatch.setattr(asyncio, "wait_for", track_deadline)
    conn.reader.read_varint = read_type
    conn.receive_data = read_data
    conn.send_block = AsyncMock(side_effect=send)
    task = asyncio.create_task(
        conn.execute(
            "INSERT INTO t RETURNING (SELECT x) VALUES",
            [(1,), (2,)],
            with_column_types=True,
            settings={"insert_block_size": 1},
        )
    )
    try:
        await wait_for(packet_started.wait(), timeout=2)
        await wait_for(upload_progress.wait(), timeout=2)
        assert chunks_written == 1
        assert receive_calls == 2  # Only the sample and TimezoneUpdate reads are timed so far.
        assert not task.done()
        release_upload.set()
        await wait_for(deadline_started.wait(), timeout=2)
        if timeout_after_upload:
            with pytest.raises(SocketTimeoutError):
                await wait_for(task, timeout=2)
            assert not conn.connected
        else:
            release_packet.set()
            assert await wait_for(task, timeout=2) == ([], columns)
            assert conn.connected
        assert not conn.is_query_executing
        assert num_blocks == 2
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["exception", "eos", "cancel"])
async def test_insert_returning_stops_writer_before_releasing_query(failure):
    conn = _query_cancel_connection()
    conn.server_info = ServerInfo("ClickHouse", 26, 11, 12, 54497, "UTC", "", 54497)
    conn.reader.read_str = AsyncMock(return_value="")
    writer_started, writer_stopping, release_writer = (asyncio.Event() for _ in range(3))
    fault = ServerException("insert failed", 36)
    if failure == "exception":
        terminal = ServerPacket.EXCEPTION
    else:
        terminal = ServerPacket.END_OF_STREAM
    packets = iter([ServerPacket.DATA, ServerPacket.TIMEZONE_UPDATE, terminal])

    async def read_type():
        packet_type = next(packets)
        if packet_type == terminal:
            await writer_started.wait()
            if failure == "cancel":
                await asyncio.Future()
        return packet_type

    async def send_block(block):
        try:
            writer_started.set()
            await asyncio.Future()
        finally:
            writer_stopping.set()
            await release_writer.wait()

    conn.reader.read_varint = read_type
    conn.receive_data = AsyncMock(return_value=RowOrientedBlock([("x", "UInt8")]))
    conn.receive_exception = AsyncMock(return_value=fault)
    conn.send_block = AsyncMock(side_effect=send_block)
    abort = conn.writer.writer.transport.abort
    task = asyncio.create_task(conn.execute("INSERT INTO t RETURNING (SELECT x) VALUES", [(1,)]))
    try:
        await asyncio.wait_for(writer_started.wait(), timeout=2)
        if failure == "cancel":
            task.cancel()
        await asyncio.wait_for(writer_stopping.wait(), timeout=2)
        abort.assert_called_once()
        assert conn.is_query_executing
        assert await conn.cancel() is False
        release_writer.set()
        expected = {
            "exception": ServerException,
            "eos": UnexpectedPacketFromServerError,
            "cancel": asyncio.CancelledError,
        }[failure]
        with pytest.raises(expected) as exc:
            await asyncio.wait_for(task, timeout=2)
        if failure == "exception":
            assert exc.value is fault
        assert not conn.is_query_executing
        assert not conn.connected
        assert conn.send_block.await_count == 1
    finally:
        release_writer.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
async def test_insert_returning_aborts_when_reader_misses_cancellation():
    conn = _query_cancel_connection()
    conn.server_info = ServerInfo("ClickHouse", 26, 11, 12, 54497, "UTC", "", 54497)
    conn.reader.read_str = AsyncMock(return_value="")
    closed, upload_done, reading = (asyncio.Event() for _ in range(3))
    columns = [("x", "UInt8")]
    packets = iter([ServerPacket.DATA, ServerPacket.TIMEZONE_UPDATE])
    conn.reader.read_varint = AsyncMock(side_effect=packets)
    conn.receive_data = AsyncMock(return_value=RowOrientedBlock(columns))
    conn.send_block = AsyncMock()
    conn._allow_query_cancel = Mock(side_effect=lambda owner: upload_done.set())
    receive = conn._receive_packet
    transport = conn.writer.writer.transport
    transport.abort.side_effect = closed.set
    response_reads = 0

    async def read(**kwargs):
        nonlocal response_reads
        if "while_sending" not in kwargs:
            return await receive(**kwargs)
        response_reads += 1
        if response_reads == 1:
            await upload_done.wait()
            reading.set()
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                # Python 3.9/3.10 wait_for can return a concurrently completed packet
                # instead of propagating cancellation. The next read needs an aborted socket.
                packet = Packet()
                packet.type = ServerPacket.DATA
                packet.block = RowOrientedBlock(columns)
                return packet
        await closed.wait()
        raise NetworkError("transport closed")

    conn._receive_packet = read
    task = asyncio.create_task(conn.execute("INSERT INTO t RETURNING (SELECT x) VALUES", [(1,)]))
    try:
        await asyncio.wait_for(reading.wait(), timeout=2)
        task.cancel()
        done, _ = await asyncio.wait({task}, timeout=1)
        assert task in done
        with pytest.raises(asyncio.CancelledError):
            await task
        transport.abort.assert_called_once()
        assert not conn.connected
        assert not conn.is_query_executing
    finally:
        closed.set()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.no_clickhouse
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("INSERT INTO returning (x) VALUES", None),
        ("INSERT INTO `returning` (x) VALUES", None),
        ("INSERT INTO t (returning) VALUES", None),
        ("INSERT INTO report$daily RETURNING (SELECT x) VALUES", True),
        ("INSERT INTO t RETURNING (SELECT x) SELECT x FROM foo$input('x UInt8')", False),
        ("INSERT INTO t SELECT 'RETURNING (SELECT x) VALUES'", None),
        ("INSERT INTO t VALUES ($tag$RETURNING (SELECT x)$tag$)", None),
        ("INSERT INTO t /* a /* nested */ RETURNING (SELECT x) */ VALUES", None),
        ("INSERT INTO t // RETURNING (SELECT x)\nVALUES", None),
        ("INSERT INTO t VALUES (1) /* RETURNING (SELECT 1) */", None),
        ("WITH (SELECT 'RETURNING') AS val INSERT INTO t SELECT val", None),
        ("WITH 1 AS insert INSERT INTO t RETURNING (SELECT x) VALUES", True),
        (
            "WITH src AS (SELECT x FROM input('x UInt64')) INSERT INTO t "
            "RETURNING (SELECT x) SELECT x FROM src FORMAT Native",
            True,
        ),
        ('INSERT INTO t ("values") RETURNING (SELECT (SELECT 1), $v$) VALUES($v$) VALUES', True),
        ('INSERT INTO "x"."values" (x) RETURNING (SELECT x) VALUES', True),
        ("INSERT INTO FUNCTION null('x UInt8') RETURNING (SELECT x) FORMAT Native", True),
        ("/* a /* b */ c */ INSERT INTO t RETURNING (SELECT 'VALUES') VALUES -- end", True),
        ("INSERT INTO t RETURNING (SELECT x) SELECT x FROM input('x UInt8') FORMAT Native", True),
        (
            "INSERT INTO t RETURNING (SELECT x) SELECT x FROM input('x UInt8') AS format FORMAT Native",
            True,
        ),
        (
            "INSERT INTO t RETURNING (SELECT x) SELECT x FROM input('x UInt8, format UInt8') "
            "ORDER BY format DESC FORMAT /* separator */ Native",
            True,
        ),
        ("INSERT INTO t RETURNING (SELECT x) FORMAT TSV\n5", False),
        ("INSERT INTO t RETURNING (SELECT x) VALUES (1)", False),
        ("INSERT INTO t RETURNING (SELECT x) SELECT * FROM values('x UInt8', (1))", False),
        ("INSERT INTO t RETURNING (SELECT x) (SELECT 1)", False),
    ],
)
def test_find_insert_returning_in_header_only(query, expected):
    result = _insert_returning_query(query)
    if expected is None:
        assert result is None
    else:
        assert result == (expected, query)


@pytest.mark.no_clickhouse
def test_inline_text_is_not_a_native_insert_returning_input_source():
    with pytest.raises(ProgrammingError, match="FORMAT Native"):
        _insert_returning_query(
            "INSERT INTO t RETURNING (SELECT x) SELECT x FROM input('x UInt8') FORMAT TSV\n5"
        )


@asynccontextmanager
async def create_table(connection, spec):
    await connection.execute("DROP TABLE IF EXISTS test.test")
    await connection.execute(f"CREATE TABLE test.test ({spec}) engine=Memory")

    try:
        yield
    finally:
        await connection.execute("DROP TABLE test.test")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "spec, data, expected",
    [
        ("a Int8, b String", [(None, None)], [(0, "")]),
        ("a LowCardinality(String)", [(None,)], [("",)]),
        ("a Tuple(Int32, Int32)", [(None,)], [((0, 0),)]),
        ("a Array(Array(Int32))", [(None,)], [([],)]),
        ("a Map(String, UInt64)", [(None,)], [({},)]),
        ("a Nested(i Int32)", [(None,)], [([],)]),
    ],
    ids=[
        "int and string",
        "lowcardinaly string",
        "tuple",
        "array",
        "map",
        "nested",
    ],
)
async def test_input_format_null_as_default(proto_conn, spec, data, expected):
    for enabled in (True, False):
        proto_conn.client_settings["input_format_null_as_default"] = enabled

        async with create_table(proto_conn, spec):
            try:
                await proto_conn.execute("INSERT INTO test.test VALUES", data)
            except:  # noqa
                assert not enabled
                return

            assert await proto_conn.execute("SELECT * FROM test.test") == expected


@pytest.mark.asyncio
async def test_live_view_requires_explicit_enablement(proto_conn: ProtoConnection) -> None:
    await proto_conn.execute("DROP TABLE IF EXISTS test.test")
    await proto_conn.execute("CREATE TABLE test.test (x Int8) ENGINE=Memory;")
    await proto_conn.execute("SET allow_experimental_live_view = 0")
    await proto_conn.execute("DROP VIEW IF EXISTS lv")
    try:
        await proto_conn.execute("CREATE LIVE VIEW lv AS SELECT sum(x) FROM test.test")
    except ServerException as exc:
        if exc.code == ErrorCode.SYNTAX_ERROR and "LIVE VIEW" in exc.message:
            pytest.skip("ClickHouse no longer supports LIVE VIEW")
        assert exc.code == ErrorCode.SUPPORT_IS_DISABLED
    else:
        pytest.fail("LIVE VIEW should require explicit enablement")


@pytest.mark.asyncio
async def test_watch_zero_limit(proto_conn: ProtoConnection) -> None:
    await proto_conn.execute("DROP TABLE IF EXISTS test.test")
    await proto_conn.execute("CREATE TABLE test.test (x Int8) ENGINE=Memory;")
    await proto_conn.execute("SET allow_experimental_live_view = 1")
    await proto_conn.execute("DROP VIEW IF EXISTS lv")
    try:
        await proto_conn.execute("CREATE LIVE VIEW lv AS SELECT sum(x) FROM test.test")
    except ServerException as exc:
        if exc.code == ErrorCode.SYNTAX_ERROR and "LIVE VIEW" in exc.message:
            pytest.skip("ClickHouse no longer supports LIVE VIEW")
        raise
    await proto_conn.execute("INSERT INTO test.test VALUES (10)")

    results = await proto_conn.execute_iter("WATCH lv LIMIT 0")
    async for data in results:
        assert data == (10, 1)


def _conn_with_utc_server(**kwargs) -> ProtoConnection:
    """A connection whose negotiated server timezone is known.

    Only an aware value rebased onto that timezone is spelled as a typed
    literal, so the spelling cannot be exercised without one.
    """

    conn = ProtoConnection(**kwargs)
    conn.context.server_info = ServerInfo(
        name="ClickHouse",
        version_major=25,
        version_minor=4,
        version_patch=0,
        revision=54483,
        timezone="UTC",
        display_name="test",
        used_revision=54483,
    )
    return conn


AWARE_VALUE = datetime(2026, 7, 25, 17, 33, 45, 123456, tzinfo=dt_timezone.utc)
TYPED_VALUE = "fromUnixTimestamp64Micro(1785000825123456)"


@pytest.mark.no_clickhouse
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "SELECT count() FROM t WHERE ts >= %(value)s",
            "fromUnixTimestamp64Micro(1785000825123456)",
        ),
        (
            "ALTER TABLE t UPDATE ts = %(value)s WHERE seq = 1",
            "fromUnixTimestamp64Micro(1785000825123456)",
        ),
        (
            "INSERT INTO t SELECT * FROM u WHERE ts >= %(value)s",
            "fromUnixTimestamp64Micro(1785000825123456)",
        ),
        # A data section parses through the input format, where servers before
        # 25.4 refuse a typed literal, so substitution falls back to a bare string.
        (
            "INSERT INTO t (ts) VALUES (%(value)s)",
            "'2026-07-25 17:33:45.123456'",
        ),
        (
            "INSERT INTO t (ts) FORMAT Values (%(value)s)",
            "'2026-07-25 17:33:45.123456'",
        ),
    ],
)
def test_datetime_spelling_follows_the_statement_context(query, expected):
    conn = _conn_with_utc_server()

    substituted = conn._substitute(query, {"value": AWARE_VALUE})

    assert expected in substituted


@pytest.mark.no_clickhouse
def test_typed_datetime_literals_can_be_turned_off():
    conn = _conn_with_utc_server(typed_datetime_literals=False)

    substituted = conn._substitute(
        "SELECT count() FROM t WHERE ts >= %(value)s",
        {"value": AWARE_VALUE},
    )

    assert substituted.endswith("'2026-07-25 17:33:45.123456'")


@pytest.mark.no_clickhouse
def test_typed_datetime_literals_can_be_turned_off_by_environment(monkeypatch):
    monkeypatch.setenv(TYPED_DATETIME_ENV, "off")
    conn = ProtoConnection()

    assert conn.typed_datetime_literals is False


@pytest.mark.no_clickhouse
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("INSERT INTO t (a) VALUES (1)", True),
        ("  insert into t values (1)", True),
        ("INSERT INTO t (a) VALUES", True),
        # ClickHouse takes several of these keywords as ordinary identifiers,
        # and a column list must not answer where the rows come from.
        ("INSERT INTO t (format, ts) VALUES (%(format)s, %(ts)s)", True),
        ("INSERT INTO t (from, ts) VALUES (%(from)s, %(ts)s)", True),
        ("INSERT INTO t (select, values, ts) VALUES (1, 2, %(ts)s)", True),
        # FORMAT Values reaches the same parser under another spelling, and
        # every other format takes its data in a syntax of its own.
        ("INSERT INTO t FORMAT Values\n(%(value)s)", True),
        ("INSERT INTO t (a, ts) FORMAT Values (1, %(ts)s)", True),
        ("INSERT INTO t FORMAT JSONEachRow", True),
        ("INSERT INTO t FORMAT CSV\n1,2", True),
        # values(...) is a table function feeding a query, not a data section.
        (
            "INSERT INTO dst SELECT * FROM values('ts DateTime64(6)', (1)) WHERE ts >= %(v)s",
            False,
        ),
        ("INSERT INTO dst WITH x AS (SELECT 1) SELECT * FROM x", False),
        ("INSERT INTO t SELECT * FROM u WHERE note = $tag$ VALUES $tag$", False),
        # The words carry no weight inside a comment or a string, and treating
        # them as a VALUES section would drop the fraction from this filter.
        ("SELECT 1 FROM t WHERE ts >= %(v)s -- INSERT INTO x VALUES", False),
        ("SELECT 1 FROM t WHERE ts >= %(v)s # INSERT INTO x VALUES", False),
        ("#!INSERT INTO x VALUES\nSELECT 1 FROM t WHERE ts >= %(v)s", False),
        ("/* INSERT INTO x VALUES (1) */ SELECT 1 FROM t WHERE ts >= %(v)s", False),
        ("SELECT 1 FROM t WHERE note = 'INSERT INTO x VALUES'", False),
        ("INSERT INTO t SELECT * FROM u WHERE note = 'VALUES'", False),
        ("INSERT INTO t SELECT * FROM u WHERE ts >= %(v)s", False),
        ("ALTER TABLE t UPDATE a = %(v)s WHERE seq = 1", False),
    ],
)
def test_data_section_detection_ignores_comments_and_literals(query, expected):
    assert has_data_section(query) is expected


@pytest.mark.no_clickhouse
def test_typed_spelling_survives_a_comment_that_mentions_values():
    conn = _conn_with_utc_server()

    substituted = conn._substitute(
        "SELECT count() FROM t WHERE ts >= %(value)s -- INSERT INTO x VALUES",
        {"value": AWARE_VALUE},
    )

    assert TYPED_VALUE in substituted


@pytest.mark.no_clickhouse
def test_naive_values_keep_the_bare_spelling_whatever_the_context():
    """Their zone belongs to the target column, which only the server knows."""

    conn = _conn_with_utc_server()

    substituted = conn._substitute(
        "SELECT count() FROM t WHERE ts >= %(value)s",
        {"value": datetime(2026, 7, 25, 17, 33, 45, 123456)},
    )

    assert substituted.endswith("'2026-07-25 17:33:45.123456'")
