import asyncio
import builtins
import importlib.util
import ssl
import struct
from unittest.mock import AsyncMock, Mock

import pytest

from asynch.connection import Connection
from asynch.errors import (
    ChecksumDoesntMatchError,
    DataError,
    ErrorCode,
    InterfaceError,
    NetworkError,
    PartiallyConsumedQueryError,
    ServerException,
    SocketTimeoutError,
    UnexpectedPacketFromServerError,
)
from asynch.proto import constants
from asynch.proto.block import BlockInfo, RowOrientedBlock
from asynch.proto.compression import import_cityhash
from asynch.proto.compression.lz4 import Compressor as LZ4Compressor
from asynch.proto.connection import Connection as ProtoConnection
from asynch.proto.context import ExecuteContext
from asynch.proto.protocol import ClientPacket, CompressionMethodByte, ServerPacket
from asynch.proto.streams.block import BlockReader, BlockWriter
from asynch.proto.streams.buffered import (
    BufferedReader,
    BufferedWriter,
    CompressedBufferedReader,
    ReaderMetrics,
)
from tests.test_proto.protocol_helpers import (
    assert_reader_exhausted,
    make_buffered_reader,
    make_revision_connection,
)

pytestmark = pytest.mark.no_clickhouse


def _wire_stream():
    stream = Mock(drain=AsyncMock(), wait_closed=AsyncMock())
    stream.get_extra_info.return_value = None
    stream.is_closing.return_value = False
    return stream


def _query_connection(*, with_pong=True, conn=None):
    conn = conn or ProtoConnection(metrics=True)
    conn.connected = True
    conn._loop = asyncio.get_running_loop()
    conn.server_info = Mock(used_revision=0)
    conn.context.server_info = conn.server_info
    source = asyncio.StreamReader()
    stream = _wire_stream()
    conn.reader = BufferedReader(source, metrics=ReaderMetrics())
    conn.writer = BufferedWriter(stream)
    conn.block_reader = conn.get_block_reader()
    conn.block_writer = conn.get_block_writer()
    conn.connect = AsyncMock(side_effect=AssertionError("unexpected reconnect"))
    if with_pong:
        source.feed_data(bytes([ServerPacket.PONG]))
    return conn, source, stream


async def _exception_body(code, message, nested=b""):
    writer = BufferedWriter()
    await writer.write_int32(code)
    await writer.write_str("DB::Exception")
    await writer.write_str(message)
    await writer.write_str("stack trace")
    await writer.write_uint8(bool(nested))
    await writer.write_bytes(nested)
    return bytes(writer.buffer)


async def _exception_packet(code=ErrorCode.UNKNOWN_DATABASE, nested=b""):
    body = await _exception_body(code, "query rejected", nested)
    return bytes([ServerPacket.EXCEPTION]) + body


async def _hello_packet(revision=54458):
    writer = BufferedWriter()
    await writer.write_varint(ServerPacket.HELLO)
    await writer.write_str("ClickHouse")
    await writer.write_varint(24)
    await writer.write_varint(3)
    await writer.write_varint(revision)
    await writer.write_str("UTC")
    await writer.write_str("server")
    await writer.write_varint(1)
    return bytes(writer.buffer)


def _assert_handshake_cleared(conn):
    assert conn.connected is False and not conn.is_query_executing
    assert conn.reader is conn.writer is None
    assert conn.block_reader is conn.block_reader_raw is conn.block_writer is None
    assert conn.server_info is conn.context.server_info is None
    assert conn._loop is None


async def _data_packet(conn, rows):
    writer = BufferedWriter()
    await writer.write_varint(ServerPacket.DATA)
    block = RowOrientedBlock([("value", "UInt8")], rows)
    await BlockWriter(conn.reader, writer, conn.context).write(block)
    return bytes(writer.buffer)


_REPLICATED_REVISION = constants.DBMS_MIN_REVISION_WITH_REPLICATED_SERIALIZATION
_NULLABLE_SPARSE_REVISION = constants.DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION


def _end_of_sparse(defaults):
    return bytes([0x80 | defaults]) + b"\x80" * 7 + b"\x40"


async def _serialized_block(revision, rows, *columns):
    writer = BufferedWriter()
    await BlockInfo().write(writer, revision)
    await writer.write_varint(len(columns))
    await writer.write_varint(rows)
    for name, spec, wire in columns:
        await writer.write_str(name)
        await writer.write_str(spec)
        await writer.write_bytes(wire)
    return bytes(writer.buffer)


async def _read_serialized_block(revision, rows, *columns):
    conn = make_revision_connection(revision)
    payload = await _serialized_block(revision, rows, *columns)
    reader = make_buffered_reader(payload)
    block = await BlockReader(reader, conn.writer, conn.context).read()
    await assert_reader_exhausted(reader)
    return block.get_rows()


@pytest.mark.parametrize(
    "revision, wire, logical",
    [
        (
            _REPLICATED_REVISION,
            b"\x00\x01\x00\x01\x00\x01\x00\x00\x00\x07\x00",
            [None, 0, None, 7, None],
        ),
        (
            _NULLABLE_SPARSE_REVISION,
            b"\x01\x01\x01\x01" + _end_of_sparse(1) + b"\x00\x07",
            [None, 0, None, 7, None],
        ),
        (_NULLABLE_SPARSE_REVISION, b"\x01\x01" + _end_of_sparse(5), [None] * 5),
    ],
)
async def test_nullable_sparse_native_payload(revision, wire, logical):
    assert await _read_serialized_block(
        revision, 5, ("n", "Nullable(UInt8)", wire), ("tail", "UInt8", b"\x00\x0b\x0c\x0d\x0e\x0f")
    ) == list(zip(logical, range(11, 16)))


@pytest.mark.parametrize("width", [1, 2, 4, 8])
async def test_replicated_native_payload(width):
    indexes = b"".join(i.to_bytes(width, "little") for i in (1, 0, 1, 2))
    # The replicated values use their own row count and the ordinary Nullable null map.
    wire = bytes([1, 4, 4, width]) + indexes + b"\x03\x01\x00\x00\x00\x03\x07"
    assert await _read_serialized_block(
        _REPLICATED_REVISION,
        4,
        ("n", "Nullable(UInt8)", wire),
        ("tail", "UInt8", b"\x00\x0b\x0c\x0d\x0e"),
    ) == [(3, 11), (None, 12), (3, 13), (7, 14)]


async def test_replicated_payload_can_contain_unreferenced_nested_values():
    # One output row references index 2 in a three-row nested column.
    wire = b"\x01\x04\x01\x01\x02\x03\x07\x08\x09"
    assert await _read_serialized_block(
        _REPLICATED_REVISION, 1, ("v", "UInt8", wire), ("tail", "UInt8", b"\x00\x0b")
    ) == [(9, 11)]


@pytest.mark.parametrize("revision", [_REPLICATED_REVISION, _NULLABLE_SPARSE_REVISION])
async def test_tuple_child_nullable_sparse_is_selected_by_its_kind(revision):
    # NativeWriter's downgrade checks the top-level type, not the Nullable tuple child.
    wire = b"\x01\x00\x01\x00\x01\x01" + _end_of_sparse(1) + b"\x00\x07\x01\x02\x03\x04\x05"
    assert await _read_serialized_block(
        revision,
        5,
        ("v", "Tuple(Nullable(UInt8), UInt8)", wire),
        ("tail", "UInt8", b"\x00\x0b\x0c\x0d\x0e\x0f"),
    ) == [((None, 1), 11), ((0, 2), 12), ((None, 3), 13), ((7, 4), 14), ((None, 5), 15)]


async def test_replicated_tuple_metadata_precedes_nested_state_prefix():
    wire = (
        b"\x01\x04\x00\x01"  # flag, Replicated tuple, Default LowCardinality, Sparse UInt8
        + struct.pack("<Q", 1)  # LowCardinality state prefix, before replication indexes
        + b"\x03\x01\x01\x00\x01\x02"  # 3 indexes of width 1, 2 nested tuples
        + struct.pack("<QQ", 0x600, 2)
        + b"\x01x\x01y"
        + struct.pack("<Q", 2)
        + b"\x00\x01"
        + b"\x01"
        + _end_of_sparse(0)
        + b"\x09"
    )
    assert await _read_serialized_block(
        _REPLICATED_REVISION,
        3,
        ("v", "Tuple(LowCardinality(String), UInt8)", wire),
        ("tail", "UInt8", b"\x00\x0b\x0c\x0d"),
    ) == [(("y", 9), 11), (("x", 0), 12), (("y", 9), 13)]


@pytest.mark.parametrize(
    "wire",
    [
        b"\x00\x01\x00\x00\x01y\x00\x09",  # dense Nullable(Tuple)
        b"\x01\x04\x02\x01\x00\x01\x02\x01\x00\x00\x01y\x00\x09",
    ],
)
async def test_nullable_tuple_native_payload_has_no_element_kinds(wire):
    assert await _read_serialized_block(
        _REPLICATED_REVISION,
        2,
        ("v", "Nullable(Tuple(String, UInt8))", wire),
        ("tail", "UInt8", b"\x00\x0b\x0c"),
    ) == [(None, 11), (("y", 9), 12)]


async def test_replicated_over_nullable_sparse_stack():
    stack = b"\x01\x05\x03\x00\x01\x03"  # [Default, Sparse, Replicated]
    replication = b"\x04\x01\x01\x00\x01\x00\x02"  # 4 indexes of width 1, 2 nested rows
    wire = stack + replication + b"\x01" + _end_of_sparse(0) + b"\x00"
    assert await _read_serialized_block(
        _NULLABLE_SPARSE_REVISION,
        4,
        ("v", "Nullable(UInt8)", wire),
    ) == [(0,), (None,), (0,), (None,)]


async def test_zero_row_custom_metadata_does_not_consume_next_column_or_state_prefix():
    assert (
        await _read_serialized_block(
            _NULLABLE_SPARSE_REVISION,
            0,
            ("v", "Tuple(LowCardinality(String), UInt8)", b"\x01\x04\x00\x00"),
            ("tail", "UInt8", b"\x00"),
        )
        == []
    )


_STRING_SIZE_REVISION = 54492


@pytest.mark.parametrize("revision", [54491, _STRING_SIZE_REVISION])
@pytest.mark.parametrize("as_bytes", [False, True])
async def test_native_string_layout_at_negotiated_revision(revision, as_bytes):
    conn = make_revision_connection(revision)
    conn.server_info.revision = 54497
    conn.context.client_settings = {"strings_as_bytes": as_bytes, "strings_encoding": "utf-8"}
    values = [(b"",), ("€".encode(),), (b"\xff\x00",), (b"x\x00y",)]
    native_values = values if as_bytes else [("",), ("€",), (b"\xff\x00",), ("x\x00y",)]
    wire = (
        struct.pack("<4Q", 0, 3, 5, 8) + b"\xe2\x82\xac\xff\x00x\x00y"
        if revision == _STRING_SIZE_REVISION
        else b"\x00\x03\xe2\x82\xac\x02\xff\x00\x03x\x00y"
    )
    payload = await _serialized_block(
        revision, 4, ("v", "String", b"\x00" + wire), ("tail", "UInt8", b"\x00\x01\x02\x03\x04")
    )
    reader = make_buffered_reader(payload)
    reader.buffer_max_size = 3  # Offsets and values can straddle any buffer boundary.
    block = await BlockReader(reader, conn.writer, conn.context).read()
    expected = [(value, i) for i, (value,) in enumerate(native_values, 1)]
    assert block.get_rows() == expected
    await assert_reader_exhausted(reader)

    writer = BufferedWriter()
    await BlockWriter(reader, writer, conn.context).write(
        RowOrientedBlock([("v", "String"), ("tail", "UInt8")], expected)
    )
    assert bytes(writer.buffer) == payload


async def test_native_size_stream_uses_compact_nullable_sparse_count():
    stack = b"\x01\x05\x03\x00\x01\x03"
    replication = b"\x04\x01\x01\x00\x01\x00\x02"
    compact = b"\x01" + _end_of_sparse(0) + struct.pack("<Q", 2) + b"ab"
    assert await _read_serialized_block(
        _STRING_SIZE_REVISION,
        4,
        ("v", "Nullable(String)", stack + replication + compact),
        ("all_null", "Nullable(String)", b"\x01\x01" + _end_of_sparse(4)),
        ("tail", "UInt8", b"\x00\x01\x02\x03\x04"),
    ) == [("ab", None, 1), (None, None, 2), ("ab", None, 3), (None, None, 4)]


async def test_native_string_size_stream_checks_offsets_across_batches(monkeypatch):
    monkeypatch.setattr("asynch.proto.columns.stringcolumn._OFFSETS_PER_BATCH", 2)
    wire = b"\x00" + struct.pack("<3Q", 0, 3, 4) + b"abcx"
    assert await _read_serialized_block(
        _STRING_SIZE_REVISION, 3, ("v", "String", wire), ("tail", "UInt8", b"\x00\x01\x02\x03")
    ) == [("", 1), ("abc", 2), ("x", 3)]
    descending = b"\x00" + struct.pack("<3Q", 0, 3, 2)
    with pytest.raises(DataError, match="String offsets.*decreas"):
        await _read_serialized_block(_STRING_SIZE_REVISION, 3, ("v", "String", descending))


@pytest.mark.parametrize(
    "rows,wire,message",
    [
        (2, struct.pack("<2Q", 2, 1), "String offsets.*decreas"),
        (1, struct.pack("<Q", 1 << 63), "String payload.*limit"),
        (1_000_000_001, b"", "String offset count.*limit"),
    ],
)
async def test_invalid_native_string_size_stream(rows, wire, message):
    with pytest.raises(DataError, match=message):
        await _read_serialized_block(_STRING_SIZE_REVISION, rows, ("v", "String", b"\x00" + wire))


@pytest.mark.parametrize(
    "revision, spec, wire, message",
    [
        (_REPLICATED_REVISION, "UInt8", b"\x02", "custom serialization flag"),
        (_REPLICATED_REVISION, "UInt8", b"\x01\xff", "serialization kind"),
        (_REPLICATED_REVISION, "UInt8", b"\x01\x02", "serialization kind"),
        (_REPLICATED_REVISION, "UInt8", b"\x01\x03", "serialization kind"),
        (_REPLICATED_REVISION, "UInt8", b"\x01\x05\x03\x00\x03\x01", "serialization kind stack"),
        (
            _REPLICATED_REVISION,
            "UInt8",
            b"\x01\x05" + b"\x80" * 10,
            "serialization kind count.*VarUInt",
        ),
        (_REPLICATED_REVISION, "UInt8", b"\x01\x04\x02", "Replicated.*row count"),
        (_REPLICATED_REVISION, "UInt8", b"\x01\x04\x01\x03", "Replicated.*index width"),
        (_REPLICATED_REVISION, "UInt8", b"\x01\x04\x01\x01\x01\x01", "Replicated.*index.*bounds"),
        (_REPLICATED_REVISION, "UInt8", b"\x01\x04\x01\x01\x00\x00", "Replicated.*index.*bounds"),
        (
            _REPLICATED_REVISION,
            "UInt8",
            b"\x01\x04\x01\x01\x00" + b"\x80" * 9 + b"\x01",  # 2**63 nested rows
            "Replicated.*payload",
        ),
        (
            _NULLABLE_SPARSE_REVISION,
            "Nullable(UInt8)",
            b"\x01\x01" + _end_of_sparse(2),
            "Sparse.*row count",
        ),
    ],
)
async def test_invalid_native_serialization(revision, spec, wire, message):
    with pytest.raises(DataError, match=message):
        await _read_serialized_block(revision, 1, ("v", spec, wire))


@pytest.mark.parametrize(
    "revision, rows, spec, wire",
    [
        pytest.param(_REPLICATED_REVISION, 1, "UInt8", b"", id="custom serialization flag"),
        pytest.param(_REPLICATED_REVISION, 1, "UInt8", b"\x01", id="kind"),
        pytest.param(_REPLICATED_REVISION, 1, "UInt8", b"\x01\x05\x03\x00\x01", id="kind stack"),
        pytest.param(
            _REPLICATED_REVISION, 1, "LowCardinality(String)", b"\x01\x04\x01", id="state prefix"
        ),
        pytest.param(
            _REPLICATED_REVISION, 1, "UInt8", b"\x01\x04\x01\x02\x00", id="replicated indexes"
        ),
        pytest.param(
            _REPLICATED_REVISION, 1, "UInt8", b"\x01\x04\x01\x01\x00\x01", id="replicated integer"
        ),
        pytest.param(
            _REPLICATED_REVISION,
            1,
            "String",
            b"\x01\x04\x01\x01\x00\x01\x04x",
            id="replicated string",
        ),
        pytest.param(
            _NULLABLE_SPARSE_REVISION, 1, "Nullable(UInt8)", b"\x01\x01\x00", id="sparse offset"
        ),
        pytest.param(
            _STRING_SIZE_REVISION,
            2,
            "String",
            b"\x00" + struct.pack("<Q", 2) + b"\x01",
            id="string offsets",
        ),
        pytest.param(
            _STRING_SIZE_REVISION,
            2,
            "String",
            b"\x00" + struct.pack("<2Q", 0, 2) + b"x",
            id="string payload",
        ),
    ],
)
async def test_truncated_native_payload_is_a_network_error(revision, rows, spec, wire):
    with pytest.raises(NetworkError):
        await _read_serialized_block(revision, rows, ("v", spec, wire))


@pytest.mark.parametrize(
    "revision,rows,spec,wire,message",
    [
        (_REPLICATED_REVISION, 1, "UInt8", b"\x01\x04\x01\x03", "Replicated.*index width"),
        (
            _STRING_SIZE_REVISION,
            2,
            "String",
            b"\x00" + struct.pack("<2Q", 2, 1),
            "String offsets.*decreas",
        ),
    ],
)
async def test_malformed_native_serialization_disconnects_before_next_query(
    revision, rows, spec, wire, message
):
    conn, source, stream = _query_connection()
    conn.server_info.used_revision = revision
    malformed = await _serialized_block(revision, rows, ("v", spec, wire))
    source.feed_data(
        bytes([ServerPacket.DATA, 0]) + malformed + bytes([ServerPacket.END_OF_STREAM])
    )

    with pytest.raises(DataError, match=message):
        await conn.execute("SELECT malformed")
    assert not conn.connected and not conn.is_query_executing
    stream.close.assert_called_once()

    replacement, new_source, new_stream = _query_connection(with_pong=False)
    new_source.feed_data(
        await _data_packet(replacement, [(7,)]) + bytes([ServerPacket.END_OF_STREAM])
    )

    async def reconnect():
        conn.connected = True
        conn.reader = replacement.reader
        conn.writer = replacement.writer
        conn.server_info = replacement.server_info
        conn.context.server_info = conn.server_info
        conn.block_reader = conn.get_block_reader()
        conn.block_writer = conn.get_block_writer()

    conn.connect = AsyncMock(side_effect=reconnect)
    assert await conn.execute("SELECT 7") == [(7,)]
    assert conn.writer.writer is new_stream
    conn.connect.assert_awaited_once()


async def _execute_and_consume(conn, method, query):
    result = await getattr(conn, method)(query)
    if method != "execute":
        return [item async for item in result]
    return result


@pytest.mark.parametrize("method", ["execute", "execute_iter", "execute_with_progress"])
async def test_complete_server_error_reuses_connection_without_tracking_failed_use(method):
    conn, source, stream = _query_connection()
    original_database = conn.database
    nested = await _exception_body(ErrorCode.BAD_ARGUMENTS, "nested failure")
    source.feed_data(await _exception_packet(nested=nested))

    with pytest.raises(ServerException, match="query rejected") as exc_info:
        await _execute_and_consume(conn, method, "USE missing_database")

    assert exc_info.value.code == ErrorCode.UNKNOWN_DATABASE
    assert exc_info.value.nested.code == ErrorCode.BAD_ARGUMENTS
    assert conn._is_reusable_query_error(exc_info.value)
    assert not conn._is_reusable_query_error(ServerException("other error"))
    assert conn.database == original_database
    assert conn.connected and not conn.is_query_executing
    assert conn._metrics_query_sent_at is None
    assert conn.last_query is None
    assert conn.writer.writer is stream
    stream.close.assert_not_called()

    source.feed_data(
        bytes([ServerPacket.PONG])
        + await _data_packet(conn, [(1,)])
        + bytes([ServerPacket.END_OF_STREAM])
    )
    assert await conn.execute("SELECT 1") == [(1,)]
    assert conn.writer.writer is stream
    assert not conn._is_reusable_query_error(exc_info.value)
    conn.connect.assert_not_awaited()


@pytest.mark.parametrize("method", ["execute", "execute_iter", "execute_with_progress"])
async def test_successful_use_tracks_database_only_after_response(method):
    conn, source, _ = _query_connection()
    original_database = conn.database

    if method == "execute":
        source.feed_data(bytes([ServerPacket.END_OF_STREAM]))
        await conn.execute("USE another_database")
    else:
        result = await getattr(conn, method)("USE another_database")
        assert conn.database == original_database
        source.feed_data(bytes([ServerPacket.END_OF_STREAM]))
        assert [item async for item in result] == []

    assert conn.database == "another_database"


@pytest.mark.parametrize("method", ["execute", "execute_iter", "execute_with_progress"])
@pytest.mark.parametrize("failure", ["drop", "truncated_nested", "truncated_terminal", "parser"])
async def test_query_without_complete_response_disconnects(method, failure):
    conn, source, stream = _query_connection()
    original_database = conn.database
    expected = NetworkError
    if failure == "drop":
        source.feed_eof()
    elif failure == "truncated_terminal":
        source.feed_data(bytes([ServerPacket.END_OF_STREAM | 0x80]))
        source.feed_eof()
    elif failure == "truncated_nested":
        nested = await _exception_body(ErrorCode.BAD_ARGUMENTS, "nested failure")
        source.feed_data((await _exception_packet(nested=nested))[:-1])
        source.feed_eof()
    else:
        source.feed_data(bytes([ServerPacket.EXCEPTION]))
        conn.receive_exception = AsyncMock(side_effect=ServerException("parser failed mid-packet"))
        expected = ServerException

    with pytest.raises(expected):
        await _execute_and_consume(conn, method, "USE unconfirmed_database")

    assert conn.database == original_database
    assert conn.last_query is None
    assert not conn.connected and not conn.is_query_executing
    assert stream.write.call_args_list[0].args[0] == bytes([ClientPacket.PING])
    conn.connect.assert_not_awaited()
    stream.close.assert_called_once()


@pytest.mark.parametrize(
    "failure", ["eof", "pending_bytes", "stream_pending_bytes", "protocol_error"]
)
async def test_complete_exception_without_clean_transport_disconnects(failure):
    conn, source, stream = _query_connection()
    code = (
        ErrorCode.UNEXPECTED_PACKET_FROM_CLIENT
        if failure == "protocol_error"
        else ErrorCode.BAD_ARGUMENTS
    )
    exc_packet = await _exception_packet(code)
    reader = conn.reader
    if failure == "stream_pending_bytes":
        source = asyncio.StreamReader()
        reader = BufferedReader(source, buffer_max_size=len(exc_packet), metrics=ReaderMetrics())
        conn.reader = reader
        conn.ping = AsyncMock(return_value=True)
        source.feed_data(exc_packet + bytes([ServerPacket.DATA]))
    else:
        source.feed_data(exc_packet)
        if failure == "eof":
            source.feed_eof()
        elif failure == "pending_bytes":
            source.feed_data(bytes([ServerPacket.DATA]))

    with pytest.raises(ServerException, match="query rejected"):
        await conn.execute("SELECT 1")

    if failure == "stream_pending_bytes":
        assert reader.position == reader.current_buffer_size
        assert bytes(source._buffer) == bytes([ServerPacket.DATA])
    assert not conn.connected and not conn.is_query_executing
    stream.close.assert_called_once()


async def test_exception_while_sending_query_disconnects():
    conn, _, stream = _query_connection()
    conn.send_external_tables = AsyncMock(side_effect=ServerException("local send failed"))

    with pytest.raises(ServerException, match="local send failed"):
        await conn.execute("SELECT 1")

    assert not conn.connected and not conn.is_query_executing
    stream.close.assert_called_once()


@pytest.mark.parametrize("after_sample", [False, True])
async def test_native_insert_server_error_still_disconnects(after_sample):
    conn, source, stream = _query_connection()
    if after_sample:
        source.feed_data(await _data_packet(conn, []))
    source.feed_data(await _exception_packet(ErrorCode.UNKNOWN_TABLE))
    conn.send_data = AsyncMock(wraps=conn.send_data)

    with pytest.raises(ServerException, match="query rejected"):
        await conn.execute("INSERT INTO target VALUES", [(1,)])

    assert conn.send_data.await_count == int(after_sample)
    assert not conn.connected and not conn.is_query_executing
    stream.close.assert_called_once()


@pytest.mark.parametrize("failure", ["server_error", "bad_packet", "truncated"])
async def test_direct_connect_disconnects_on_handshake_failure(monkeypatch, failure):
    conn = ProtoConnection(alt_hosts="backup")
    source = asyncio.StreamReader()
    stream = _wire_stream()
    open_connection = AsyncMock(return_value=(source, stream))
    monkeypatch.setattr(asyncio, "open_connection", open_connection)
    attempts = 1
    if failure == "server_error":
        source.feed_data(await _exception_packet(ErrorCode.WRONG_PASSWORD))
        expected = ServerException
    elif failure == "bad_packet":
        source.feed_data(bytes([ServerPacket.PONG]))
        expected = UnexpectedPacketFromServerError
    else:
        source.feed_data((await _hello_packet())[:-1])
        source.feed_eof()
        expected = NetworkError
        attempts = len(conn.hosts)

    with pytest.raises(expected) as exc_info:
        await conn.connect()

    if failure == "server_error":
        assert exc_info.value.code == ErrorCode.WRONG_PASSWORD
    assert open_connection.await_count == attempts
    _assert_handshake_cleared(conn)
    assert stream.transport.abort.call_count == attempts
    stream.wait_closed.assert_not_awaited()


@pytest.mark.parametrize(
    "client_revision,server_revision", [(54458, 54457), (54457, 54458), (54458, 54458)]
)
async def test_connect_waits_for_complete_hello_and_negotiated_addendum(
    monkeypatch, client_revision, server_revision
):
    conn = Connection(client_revision=client_revision, settings={"quota_key": "quota"})
    source = asyncio.StreamReader()
    stream = _wire_stream()
    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(source, stream)))
    hello_sent = asyncio.Event()
    addendum_started = asyncio.Event()
    finish_addendum = asyncio.Event()

    async def drain():
        if not hello_sent.is_set():
            hello_sent.set()
        else:
            addendum_started.set()
            await finish_addendum.wait()

    stream.drain.side_effect = drain
    hello = await _hello_packet(server_revision)
    source.feed_data(hello[:-1])
    connecting = asyncio.create_task(conn.connect())
    try:
        await asyncio.wait_for(hello_sent.wait(), timeout=1)
        assert not conn.connected and not conn.opened
        assert conn._connection.server_info is None
        assert stream.write.call_args.args[0][0] == ClientPacket.HELLO
        assert not connecting.done()
        with pytest.raises(NetworkError):
            await asyncio.wait_for(conn.ping(), timeout=0.2)
        assert stream.write.call_count == 1
        source.feed_data(hello[-1:])
        needs_addendum = min(client_revision, server_revision) == 54458
        if needs_addendum:
            await asyncio.wait_for(addendum_started.wait(), timeout=1)
            assert stream.write.call_args.args[0] == b"\x05quota"
            assert not conn.connected and not conn.opened
            assert not connecting.done()
            with pytest.raises(NetworkError):
                await asyncio.wait_for(conn.ping(), timeout=0.2)
            assert stream.write.call_count == 2
            finish_addendum.set()
        await asyncio.wait_for(connecting, timeout=1)
        assert conn.connected and conn.opened
        assert stream.write.call_count == 1 + needs_addendum
    finally:
        connecting.cancel()
        await asyncio.gather(connecting, return_exceptions=True)
        conn.terminate()


async def test_addendum_write_failure_clears_negotiated_server_info(monkeypatch):
    conn = ProtoConnection()
    source = asyncio.StreamReader()
    source.feed_data(await _hello_packet())
    stream = _wire_stream()
    failure = ConnectionResetError("addendum write failed")
    stream.drain.side_effect = [None, failure]
    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(source, stream)))

    with pytest.raises(NetworkError, match="addendum write failed") as exc_info:
        await conn.connect()

    assert exc_info.value.__cause__ is failure
    _assert_handshake_cleared(conn)
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()


@pytest.mark.parametrize("with_backup", [False, True])
@pytest.mark.parametrize("stall_at", ["hello", "addendum"])
async def test_connect_timeout_covers_handshake_and_allows_failover(
    monkeypatch, with_backup, stall_at
):
    conn = ProtoConnection(alt_hosts="backup:9001" if with_backup else None, connect_timeout=0.02)
    primary_source = asyncio.StreamReader()
    backup_source = asyncio.StreamReader()
    hello = await _hello_packet()
    primary_source.feed_data(hello[:-1] if stall_at == "hello" else hello)
    backup_source.feed_data(hello)
    primary, backup = _wire_stream(), _wire_stream()

    if stall_at == "addendum":

        async def drain():
            if primary.drain.await_count == 2:
                await asyncio.Event().wait()

        primary.drain.side_effect = drain

    async def open_connection(host, port, **kwargs):
        if host == "backup":
            primary.transport.abort.assert_called_once()
            _assert_handshake_cleared(conn)
            return backup_source, backup
        return primary_source, primary

    sockets = AsyncMock(side_effect=open_connection)
    monkeypatch.setattr(asyncio, "open_connection", sockets)
    if with_backup:
        await conn.connect()
        assert conn.connected and conn.writer.writer is backup
        assert [call.args for call in sockets.await_args_list] == [
            (constants.DEFAULT_HOST, 9000),
            ("backup", 9001),
        ]
        backup.transport.abort.assert_not_called()
        conn.terminate()
    else:
        with pytest.raises(SocketTimeoutError) as exc_info:
            await conn.connect()
        assert isinstance(exc_info.value.__cause__, asyncio.TimeoutError)
        _assert_handshake_cleared(conn)
    primary.transport.abort.assert_called_once()
    primary.wait_closed.assert_not_awaited()


@pytest.mark.parametrize("stop", ["cancel", "disconnect", "terminate"])
async def test_interrupt_addendum_clears_state_and_connection_can_be_reused(monkeypatch, stop):
    conn = Connection()
    proto = conn._connection
    source = asyncio.StreamReader()
    replacement_source = asyncio.StreamReader()
    hello = await _hello_packet()
    source.feed_data(hello)
    replacement_source.feed_data(hello)
    initial, replacement = _wire_stream(), _wire_stream()
    sockets = AsyncMock(side_effect=[(source, initial), (replacement_source, replacement)])
    monkeypatch.setattr(asyncio, "open_connection", sockets)
    addendum_started = asyncio.Event()
    finish_addendum = asyncio.Event()

    async def drain():
        if initial.drain.await_count == 2:
            addendum_started.set()
            await finish_addendum.wait()

    initial.drain.side_effect = drain
    connecting = asyncio.create_task(conn.connect())
    try:
        await asyncio.wait_for(addendum_started.wait(), timeout=1)
        if stop == "cancel":
            connecting.cancel("cancelled by caller")
        elif stop == "disconnect":
            await conn.close()
        else:
            conn.terminate()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(connecting, timeout=1)
        _assert_handshake_cleared(proto)
        assert not conn.opened
        initial.transport.abort.assert_called_once()
        initial.wait_closed.assert_not_awaited()
        await conn.connect()
        assert conn.opened and not conn.closed
        assert proto.writer.writer is replacement
        replacement.transport.abort.assert_not_called()
    finally:
        finish_addendum.set()
        connecting.cancel()
        await asyncio.gather(connecting, return_exceptions=True)
        conn.terminate()


@pytest.mark.skipif(not hasattr(asyncio, "eager_task_factory"), reason="requires Python 3.12+")
async def test_connect_with_eager_tasks_can_wait_for_socket(monkeypatch):
    conn = ProtoConnection()
    source = asyncio.StreamReader()
    source.feed_data(await _hello_packet())
    stream = _wire_stream()

    async def open_connection(*args, **kwargs):
        await asyncio.sleep(0)
        return source, stream

    monkeypatch.setattr(asyncio, "open_connection", open_connection)
    loop = asyncio.get_running_loop()
    original = loop.get_task_factory()
    loop.set_task_factory(asyncio.eager_task_factory)
    try:
        await conn.connect()
        assert conn.connected and conn.writer.writer is stream
    finally:
        loop.set_task_factory(original)
        conn.terminate()


async def test_disconnect_while_opening_aborts_late_socket_without_touching_replacement(
    monkeypatch,
):
    conn = Connection()
    proto = conn._connection
    source = asyncio.StreamReader()
    source.feed_data(await _hello_packet())
    initial, replacement = _wire_stream(), _wire_stream()
    opening = asyncio.Event()
    finish_open = asyncio.Event()

    async def open_connection(*args, **kwargs):
        if sockets.await_count == 1:
            opening.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                # Model a socket that arrives as the outstanding open is interrupted.
                await finish_open.wait()
                return asyncio.StreamReader(), initial
        return source, replacement

    sockets = AsyncMock(side_effect=open_connection)
    monkeypatch.setattr(asyncio, "open_connection", sockets)
    first = asyncio.create_task(conn.connect())
    second = None
    try:
        await asyncio.wait_for(opening.wait(), timeout=1)
        await conn.close()
        _assert_handshake_cleared(proto)
        second = asyncio.create_task(conn.connect())
        finish_open.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(first, timeout=1)
        await asyncio.wait_for(second, timeout=1)
        initial.transport.abort.assert_called_once()
        initial.write.assert_not_called()
        assert conn.opened and not conn.closed and proto.writer.writer is replacement
        replacement.transport.abort.assert_not_called()
    finally:
        finish_open.set()
        tasks = [task for task in (first, second) if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        conn.terminate()


async def test_connect_preserves_cancellation_when_handshake_finishes_in_same_turn(monkeypatch):
    conn = Connection()
    proto = conn._connection
    stream = _wire_stream()
    source = asyncio.StreamReader()
    hello = await _hello_packet(54457)
    source.feed_data(hello)
    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(source, stream)))
    receive_hello = proto.receive_hello

    async def finish_handshake():
        await receive_hello()
        connecting.cancel("cancelled as Hello finished")

    async def connect_and_check_cancellation():
        with pytest.raises(asyncio.CancelledError, match="cancelled as Hello finished"):
            await conn.connect()

    proto.receive_hello = finish_handshake
    connecting = asyncio.create_task(connect_and_check_cancellation())
    await connecting

    assert not conn.opened
    _assert_handshake_cleared(proto)
    stream.transport.abort.assert_called_once()


@pytest.mark.parametrize("explicit_first", [False, True])
@pytest.mark.parametrize("cancel_waiter", [False, True])
async def test_explicit_connect_and_query_share_one_ready_handshake(
    monkeypatch, explicit_first, cancel_waiter
):
    conn = Connection(settings={"quota_key": "connection-quota"})
    proto = conn._connection
    hello = await _hello_packet()
    source = asyncio.StreamReader()
    source.feed_data(hello[:-1])
    stream = _wire_stream()
    sockets = AsyncMock(return_value=(source, stream))
    monkeypatch.setattr(asyncio, "open_connection", sockets)
    reading_hello = asyncio.Event()
    waiting = asyncio.Event()
    read = source.read

    async def observe_hello_read(size):
        reading_hello.set()
        return await read(size)

    source.read = observe_hello_read

    async def query():
        assert await proto.execute("SELECT 1", settings={"quota_key": "query-quota"}) == []

    owner, other = (conn.connect, query) if explicit_first else (query, conn.connect)

    async def wait_for_connection():
        waiting.set()
        return await other()

    initiating = asyncio.create_task(owner())
    waiter = None
    try:
        await asyncio.wait_for(reading_hello.wait(), timeout=1)
        waiter = asyncio.create_task(wait_for_connection())
        await asyncio.wait_for(waiting.wait(), timeout=1)
        assert not waiter.done()
        sockets.assert_awaited_once()
        assert stream.write.call_count == 1  # Only the client Hello, no query or probe.
        if cancel_waiter:
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            stream.transport.abort.assert_not_called()
        source.feed_data(hello[-1:])
        runs_query = not explicit_first or not cancel_waiter
        if runs_query:
            if explicit_first:
                source.feed_data(bytes([ServerPacket.PONG]))
            source.feed_data(bytes([ServerPacket.END_OF_STREAM]))
        await asyncio.wait_for(initiating, timeout=1)
        if not cancel_waiter:
            await asyncio.wait_for(waiter, timeout=1)
        assert conn.connected and proto.writer.writer is stream
        assert not proto.is_query_executing
        stream.transport.abort.assert_not_called()
        sockets.assert_awaited_once()
        writes = [call.args[0] for call in stream.write.call_args_list]
        assert writes[1] == (b"\x10connection-quota" if explicit_first else b"\x0bquery-quota")
        if not runs_query:
            assert len(writes) == 2
        elif explicit_first:
            assert writes[2] == bytes([ClientPacket.PING])
            assert writes[3][0] == ClientPacket.QUERY
        else:
            assert writes[2][0] == ClientPacket.QUERY
    finally:
        tasks = [task for task in (initiating, waiter) if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        conn.terminate()


async def test_force_connect_probes_before_starting_query():
    conn = ProtoConnection()
    conn.connected = True
    # A live connection always records its creating loop; keep the synthetic
    # state on the new invariant so force_connect probes instead of reconnecting.
    conn._loop = asyncio.get_running_loop()

    async def ping():
        assert conn.is_query_executing is False
        return True

    conn.ping = AsyncMock(side_effect=ping)

    await conn.force_connect()

    conn.ping.assert_awaited_once_with()
    assert conn.is_query_executing is True


@pytest.mark.parametrize("connected", [False, True])
async def test_force_connect_applies_query_settings_before_connect(connected):
    conn = ProtoConnection()
    conn.connected = connected
    conn.ping = AsyncMock(return_value=False)

    async def connect():
        assert conn.context.client_settings["quota_key"] == "query-quota"
        conn.connected = True

    conn.connect = AsyncMock(side_effect=connect)

    await conn.force_connect({"quota_key": "query-quota"})

    conn.connect.assert_awaited_once()


async def test_concurrent_execute_does_not_overwrite_reserved_query_settings():
    conn = ProtoConnection()
    connect_started = asyncio.Event()
    finish_connect = asyncio.Event()

    async def connect():
        connect_started.set()
        await finish_connect.wait()
        conn.connected = True

    conn.connect = connect

    async def reserve_first_query():
        context = ExecuteContext(conn, "SELECT 1", {"max_threads": 1})
        await context.__aenter__()
        return conn.context.settings

    async def reject_second_query():
        await connect_started.wait()
        context = ExecuteContext(conn, "SELECT 2", {"max_threads": 2})
        finish_connect.set()
        with pytest.raises(PartiallyConsumedQueryError):
            await context.__aenter__()

    first_query_settings, _ = await asyncio.gather(reserve_first_query(), reject_second_query())

    assert first_query_settings["max_threads"] == 1


async def test_send_cancel_writes_cancel_packet():
    conn = ProtoConnection()
    conn.writer = BufferedWriter()

    await conn.send_cancel()

    assert conn.writer.buffer == bytes([ClientPacket.CANCEL])


async def test_cancelled_packet_generator_disconnects_connection():
    conn = ProtoConnection()
    conn.receive_packet = AsyncMock(side_effect=asyncio.CancelledError)
    conn.disconnect = AsyncMock()
    conn.terminate = Mock()

    generator = conn.packet_generator()
    with pytest.raises(asyncio.CancelledError):
        await generator.__anext__()

    conn.terminate.assert_called_once()
    conn.disconnect.assert_not_awaited()


async def test_receive_packet_honors_send_receive_timeout():
    conn = ProtoConnection(send_receive_timeout=0.001)

    async def never_returns():
        await asyncio.sleep(1)

    conn._receive_packet_impl = never_returns

    with pytest.raises(SocketTimeoutError) as exc_info:
        await conn._receive_packet()

    assert isinstance(exc_info.value.__cause__, asyncio.TimeoutError)


async def test_receive_packet_timeout_aborts_transport_without_waiting_for_close():
    conn = ProtoConnection(send_receive_timeout=0.001)
    conn.connected = True
    stream = Mock(wait_closed=AsyncMock())
    conn.writer = BufferedWriter(stream)

    async def never_returns():
        await asyncio.sleep(1)

    conn._receive_packet_impl = never_returns

    with pytest.raises(SocketTimeoutError) as exc_info:
        await conn._receive_packet()

    assert isinstance(exc_info.value.__cause__, asyncio.TimeoutError)
    assert conn.connected is False
    assert conn.writer is None
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()


@pytest.mark.parametrize(
    "close_error",
    [OSError("transport closed"), ssl.SSLError("TLS shutdown failed")],
)
async def test_disconnect_swallows_non_timeout_oserror_and_aborts(close_error):
    conn = ProtoConnection()
    conn.connected = True
    stream = Mock()
    conn.writer = Mock(writer=stream, close=AsyncMock(side_effect=close_error))

    await conn.disconnect()

    assert conn.connected is False
    assert conn.writer is None
    stream.transport.abort.assert_called_once()


async def test_disconnect_timeout_aborts_and_reraises_timeout():
    conn = ProtoConnection()
    conn.connected = True
    stream = Mock()

    async def stall():
        await asyncio.Event().wait()

    conn.writer = Mock(writer=stream, close=AsyncMock(side_effect=stall))

    with pytest.raises(asyncio.TimeoutError):
        await conn.disconnect(timeout=0.01)

    assert conn.connected is False
    assert conn.writer is None
    stream.transport.abort.assert_called_once()


@pytest.mark.parametrize("buffer_size", [1, 65536])
async def test_query_drain_honors_send_receive_timeout(monkeypatch, buffer_size):
    conn = ProtoConnection(send_receive_timeout=0.01, buffer_size=buffer_size)
    stream = Mock(drain=AsyncMock(), wait_closed=AsyncMock())
    stream.get_extra_info.return_value = None
    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(Mock(), stream)))

    async def receive_hello():
        conn.server_info = Mock(used_revision=0)

    conn.receive_hello = receive_hello
    await conn.connect()
    conn.ping = AsyncMock(return_value=True)

    async def stall():
        await asyncio.Event().wait()

    stream.drain.side_effect = stall
    with pytest.raises(SocketTimeoutError) as exc_info:
        await asyncio.wait_for(conn.execute("SELECT 1"), timeout=0.5)

    assert isinstance(exc_info.value.__cause__, asyncio.TimeoutError)
    assert conn.connected is False
    assert conn.is_query_executing is False
    assert conn.writer is None
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()


async def test_cancelled_query_drain_aborts_without_waiting_for_close():
    conn = ProtoConnection()
    conn.connected = True
    conn._loop = asyncio.get_running_loop()
    conn.ping = AsyncMock(return_value=True)
    conn.server_info = Mock(used_revision=0)
    draining = asyncio.Event()

    async def stall():
        draining.set()
        await asyncio.Event().wait()

    stream = Mock(drain=AsyncMock(side_effect=stall), wait_closed=AsyncMock())
    conn.writer = BufferedWriter(stream)
    query = asyncio.create_task(conn.execute("SELECT 1"))
    await asyncio.wait_for(draining.wait(), timeout=1)

    query.cancel()
    with pytest.raises(asyncio.CancelledError):
        await query

    assert not conn.connected and not conn.is_query_executing
    assert conn.writer is None
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()


async def test_hello_drain_timeout_aborts_before_connect_failover(monkeypatch):
    conn = ProtoConnection(alt_hosts="backup", send_receive_timeout=0.01)

    async def stall():
        await asyncio.Event().wait()

    primary = Mock(drain=AsyncMock(side_effect=stall), wait_closed=AsyncMock())
    backup = Mock(drain=AsyncMock())
    primary.get_extra_info.return_value = backup.get_extra_info.return_value = None
    monkeypatch.setattr(
        asyncio, "open_connection", AsyncMock(side_effect=[(Mock(), primary), (Mock(), backup)])
    )

    async def receive_hello():
        conn.server_info = Mock(used_revision=0)

    conn.receive_hello = receive_hello
    await asyncio.wait_for(conn.connect(), timeout=0.5)

    assert conn.connected and conn.host == "backup"
    assert conn.writer.writer is backup
    primary.transport.abort.assert_called_once()
    primary.wait_closed.assert_not_awaited()


@pytest.mark.parametrize("sync_request_timeout,send_receive_timeout", [(0.01, 1), (1, 0.01)])
async def test_ping_write_honors_both_timeouts(sync_request_timeout, send_receive_timeout):
    _, conn, _, stream = _public_ping_connection(
        sync_request_timeout=sync_request_timeout, send_receive_timeout=send_receive_timeout
    )

    async def stall():
        await asyncio.Event().wait()

    stream.drain.side_effect = stream.wait_closed.side_effect = stall
    reader = conn.reader
    reader.read_varint = AsyncMock()

    assert await asyncio.wait_for(conn.ping(), timeout=0.5) is False

    assert conn.connected is False
    stream.write.assert_called_once_with(bytes([ClientPacket.PING]))
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()
    reader.read_varint.assert_not_awaited()


@pytest.mark.parametrize("with_progress", [False, True])
async def test_ping_honors_sync_request_timeout(with_progress):
    _, conn, source, _ = _public_ping_connection(sync_request_timeout=0.02)
    if with_progress:
        source.feed_data(bytes([ServerPacket.PROGRESS]))  # No payload arrives.

    assert await conn.ping() is False
    assert conn.connected is False


def _public_ping_connection(*, with_pong=False, **kwargs):
    conn = Connection(**kwargs)
    proto, source, stream = _query_connection(with_pong=with_pong, conn=conn._connection)
    proto.writer.timeout = proto.send_receive_timeout
    return conn, proto, source, stream


@pytest.mark.parametrize("revision,fields", [(54455, 5), (54460, 6), (54497, 7)])
async def test_public_ping_writes_only_one_native_packet(revision, fields):
    conn, proto, source, stream = _public_ping_connection()
    proto.server_info.used_revision = revision
    source.feed_data(bytes([ServerPacket.PROGRESS, *range(fields), ServerPacket.PONG]))

    assert await conn.ping() is None

    stream.write.assert_called_once_with(bytes([ClientPacket.PING]))
    proto.connect.assert_not_awaited()
    assert conn.connected and not conn.opened


@pytest.mark.parametrize(
    "failure,expected,cause,writes",
    [
        ("eof", NetworkError, EOFError, 0),
        ("partial", NetworkError, type(None), 1),
        ("reset", NetworkError, ConnectionResetError, 1),
        ("packet", NetworkError, UnexpectedPacketFromServerError, 1),
        ("read_timeout", SocketTimeoutError, asyncio.TimeoutError, 1),
        ("write_timeout", SocketTimeoutError, asyncio.TimeoutError, 1),
    ],
)
async def test_public_ping_fences_failed_wire_and_preserves_cause(failure, expected, cause, writes):
    write_timeout = failure == "write_timeout"
    conn, proto, source, stream = _public_ping_connection(
        sync_request_timeout=1 if write_timeout else 0.02,
        send_receive_timeout=0.02 if write_timeout else 1,
    )
    reset = ConnectionResetError("peer reset during Ping")

    async def drain():
        if failure == "reset":
            source.set_exception(reset)
        elif write_timeout:
            await asyncio.Event().wait()

    stream.drain.side_effect = drain
    if failure == "partial":
        source.feed_data(b"\x80")
    if failure in {"eof", "partial"}:
        source.feed_eof()
    elif failure == "packet":
        source.feed_data(bytes([ServerPacket.END_OF_STREAM]))

    with pytest.raises(expected) as exc_info:
        await conn.ping()

    assert isinstance(exc_info.value.__cause__, cause)
    if failure == "reset":
        assert exc_info.value.__cause__ is reset
    assert not conn.connected and proto.reader is proto.writer is None
    assert [call.args[0] for call in stream.write.call_args_list] == [
        bytes([ClientPacket.PING])
    ] * writes
    stream.transport.abort.assert_called_once()
    stream.close.assert_not_called()
    stream.wait_closed.assert_not_awaited()
    proto.connect.assert_not_awaited()


async def test_public_ping_and_refresh_leave_streamed_query_readable():
    conn, proto, source, stream = _public_ping_connection(with_pong=True)
    conn._opened = True
    result = await proto.execute_iter("SELECT 1")
    writes = stream.write.call_count

    for probe in (conn.ping, conn._refresh):
        with pytest.raises(PartiallyConsumedQueryError):
            await probe()

    assert conn.connected and conn.is_query_executing
    assert stream.write.call_count == writes
    stream.close.assert_not_called()
    stream.transport.abort.assert_not_called()
    proto.connect.assert_not_awaited()
    source.feed_data(bytes([ServerPacket.END_OF_STREAM]))
    assert [packet async for packet in result] == []
    assert not conn.is_query_executing


def test_public_ping_rejects_live_foreign_owner_without_touching_inflight_query():
    owner = asyncio.new_event_loop()

    async def start_query():
        conn, proto, source, stream = _public_ping_connection(with_pong=True)
        conn._opened = True
        result = await proto.execute_iter("SELECT 1")
        return conn, proto, source, stream, result

    try:
        conn, proto, source, stream, result = owner.run_until_complete(start_query())
        lock, writer, reader = proto._lock, proto.writer, proto.reader
        writes = stream.write.call_count

        async def reject_probes():
            for probe in (conn.ping, conn._refresh):
                with pytest.raises(InterfaceError, match="event loop"):
                    await probe()

        asyncio.run(reject_probes())
        assert (proto._lock, proto.writer, proto.reader, proto._loop) == (
            lock,
            writer,
            reader,
            owner,
        )
        assert conn.connected and conn.is_query_executing
        assert stream.write.call_count == writes
        stream.close.assert_not_called()
        stream.transport.abort.assert_not_called()
        proto.connect.assert_not_awaited()

        async def finish_query():
            source.feed_data(bytes([ServerPacket.END_OF_STREAM]))
            assert [packet async for packet in result] == []
            assert not conn.is_query_executing

        owner.run_until_complete(finish_query())
    finally:
        owner.close()


async def test_public_ping_fences_closed_foreign_owner_without_touching_its_stream():
    conn, proto, source, stream = _public_ping_connection(with_pong=True)
    owner = asyncio.new_event_loop()
    owner.close()
    proto._loop = owner
    source.at_eof = Mock(side_effect=AssertionError("foreign reader accessed"))

    with pytest.raises(NetworkError, match="event loop"):
        await conn.ping()

    assert not conn.connected and proto.reader is proto.writer is proto._loop is None
    source.at_eof.assert_not_called()
    stream.write.assert_not_called()
    stream.close.assert_not_called()
    stream.transport.abort.assert_not_called()
    proto.connect.assert_not_awaited()


async def test_public_ping_waiter_cancellation_does_not_abort_the_active_probe():
    conn, proto, source, stream = _public_ping_connection()
    writing = asyncio.Event()
    stream.write.side_effect = lambda _: writing.set()
    active = asyncio.create_task(conn.ping())
    waiter = None
    try:
        await asyncio.wait_for(writing.wait(), timeout=1)
        waiter = asyncio.create_task(conn.ping())
        await asyncio.sleep(0)
        stream.write.assert_called_once()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        assert conn.connected
        stream.transport.abort.assert_not_called()
        source.feed_data(bytes([ServerPacket.PONG]))
        assert await asyncio.wait_for(active, timeout=1) is None
    finally:
        tasks = [task for task in (active, waiter) if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_public_ping_preserves_cancellation_when_pong_arrives_in_same_turn():
    conn, proto, source, stream = _public_ping_connection()

    async def read_pong():
        checking.cancel("cancelled as Pong arrived")
        return ServerPacket.PONG

    async def ping_and_check_cancellation():
        with pytest.raises(asyncio.CancelledError, match="cancelled as Pong arrived"):
            await conn.ping()

    proto.reader.read_varint = read_pong
    checking = asyncio.create_task(ping_and_check_cancellation())
    await checking

    assert not conn.connected
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()


async def test_public_ping_does_not_fence_a_replacement_connection(monkeypatch):
    conn, proto, source, stream = _public_ping_connection()
    draining = asyncio.Event()
    closed = asyncio.Event()
    replacement_source = asyncio.StreamReader()
    replacement_stream = _wire_stream()
    replacement_source.feed_data(await _hello_packet(54455))
    monkeypatch.setattr(
        asyncio, "open_connection", AsyncMock(return_value=(replacement_source, replacement_stream))
    )

    async def finish_drain_after_close():
        draining.set()
        await closed.wait()
        raise ConnectionResetError("old writer disconnected")

    stream.drain.side_effect = finish_drain_after_close
    checking = asyncio.create_task(conn.ping())
    try:
        await asyncio.wait_for(draining.wait(), timeout=1)
        await conn.close()
        # Low-level connect replaces the stream independently of the query lock.
        await ProtoConnection.connect(proto)
        closed.set()
        with pytest.raises(NetworkError) as exc_info:
            await asyncio.wait_for(checking, timeout=1)
        assert isinstance(exc_info.value.__cause__, ConnectionResetError)
        assert conn.connected and proto.writer.writer is replacement_stream
        replacement_stream.transport.abort.assert_not_called()
        replacement_source.feed_data(bytes([ServerPacket.PONG]))
        assert await conn.ping() is None
    finally:
        checking.cancel()
        await asyncio.gather(checking, return_exceptions=True)
        conn.terminate()


async def test_refresh_reconnects_after_a_ping_timeout():
    conn, proto, _, stream = _public_ping_connection(sync_request_timeout=0.02)
    conn._opened = True
    proto.connect = AsyncMock()

    await conn._refresh()

    stream.transport.abort.assert_called_once()
    proto.connect.assert_awaited_once()


@pytest.mark.parametrize("disabled", [False, True])
async def test_force_connect_preserves_reconnect_policy_after_native_probe(disabled):
    conn, source, stream = _query_connection(with_pong=False)
    conn.disable_reconnect = disabled
    source.feed_eof()
    conn.connect = AsyncMock()

    if disabled:
        with pytest.raises(NetworkError, match="reconnect is disabled"):
            await conn.force_connect()
        conn.connect.assert_not_awaited()
        assert not conn.is_query_executing
    else:
        await conn.force_connect()
        conn.connect.assert_awaited_once()
        assert conn.is_query_executing
    stream.transport.abort.assert_called_once()
    stream.write.assert_not_called()


async def _compressed_frame(data: bytes) -> bytearray:
    compressor_writer = BufferedWriter()
    await compressor_writer.write_bytes(data)
    compressor = LZ4Compressor(compressor_writer)
    payload = bytearray([CompressionMethodByte.LZ4])
    payload.extend(await compressor.get_compressed_data(extra_header_size=1))

    frame = BufferedWriter()
    await frame.write_uint128(import_cityhash()(payload))
    await frame.write_bytes(payload)
    return frame.buffer


async def test_corrupt_compressed_checksum_is_rejected():
    frame = await _compressed_frame(b"checksum-protected payload")
    frame[0] ^= 0xFF
    stream = asyncio.StreamReader()
    stream.feed_data(frame)
    stream.feed_eof()
    raw_reader = BufferedReader(stream)
    reader = CompressedBufferedReader(raw_reader, stream)

    with pytest.raises(ChecksumDoesntMatchError):
        await reader.read_bytes(1)


async def test_complete_compressed_frame_without_a_size_is_not_a_network_error():
    payload = bytes([CompressionMethodByte.LZ4]) + struct.pack("<I", 7) + b"\x01\x02"
    frame = BufferedWriter()
    await frame.write_uint128(import_cityhash()(payload))
    await frame.write_bytes(payload)
    stream = asyncio.StreamReader()
    stream.feed_data(frame.buffer)
    stream.feed_eof()
    reader = CompressedBufferedReader(BufferedReader(stream), stream)

    with pytest.raises(struct.error):
        await reader.read_bytes(1)


async def test_truncated_fixed_width_value_is_rejected():
    stream = asyncio.StreamReader()
    stream.feed_data(b"\x01\x02")
    stream.feed_eof()
    reader = BufferedReader(stream)

    with pytest.raises(NetworkError):
        await reader.read_uint64()


def test_cityhash_dependency_contract(monkeypatch):
    expected = __import__("os").environ.get("ASYNCH_EXPECT_CITYHASH", "1") == "1"
    if expected:
        assert callable(import_cityhash())
        return

    assert importlib.util.find_spec("clickhouse_cityhash") is None

    real_import = builtins.__import__

    def import_without_cityhash(name, *args, **kwargs):
        if name.startswith("clickhouse_cityhash"):
            raise ModuleNotFoundError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", import_without_cityhash)
    with pytest.raises(ImportError, match="install clickhouse-cityhash"):
        import_cityhash()
