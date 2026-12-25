"""Which configured address a connection uses when a node drops it."""

import asyncio
import logging
import socket
import struct
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from asynch.connection import Connection
from asynch.errors import NetworkError, ServerException
from asynch.proto import constants
from asynch.proto.block import RowOrientedBlock
from asynch.proto.connection import Connection as ProtoConnection
from asynch.proto.protocol import ServerPacket
from asynch.proto.streams.buffered import BufferedWriter
from tests.test_proto.protocol_helpers import server_hello_packet

QUERY = "SELECT business"
INSERT = "INSERT INTO business VALUES"
AUTHENTICATION_FAILED = 516


def _bound_socket(port=0):
    """Hold a port without listening: clients are refused and nobody else can take it."""
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", port))
    return sock


class _Server:
    """A TCP server that expects every client to have disconnected when it exits."""

    async def __aenter__(self):
        self._handlers = []
        self._socket = _bound_socket()
        self.port = self._socket.getsockname()[1]
        await self.start()
        return self

    async def __aexit__(self, *exc_info):
        self.stop()
        self._socket.close()
        await asyncio.wait_for(asyncio.gather(*self._handlers), 5)

    async def start(self):
        self._listener = await asyncio.start_server(self._handle, sock=self._socket)

    def stop(self):
        if self._listener.is_serving():
            self._listener.close()
            self._socket = _bound_socket(self.port)

    async def _handle(self, reader, writer):
        self._handlers.append(asyncio.current_task())
        try:
            await self.serve(reader, writer)
        finally:
            writer.close()


class FakeNode(_Server):
    """Send one scripted answer to the client Hello and one to its first query."""

    def __init__(
        self, *answers: bytes, drops_client: bool = False, reset_after: float = float("inf")
    ):
        self.answers = answers
        self.drops_client = drops_client
        self.reset_after = reset_after
        self.sessions = []

    async def serve(self, reader, writer):
        session = bytearray()
        self.sessions.append(session)
        script = list(zip((constants.DBMS_NAME, "business"), self.answers))
        while data := await reader.read(65536):
            session += data
            if script and script[0][0].encode() in session:
                writer.write(script.pop(0)[1])
                if self.drops_client and not script:
                    # A full close with unread client data would send RST instead of FIN.
                    writer.write_eof()
            if len(session) > self.reset_after:
                linger = struct.pack("ii", 1, 0)
                writer.get_extra_info("socket").setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, linger
                )
                return


class Relay(_Server):
    """Stand in front of ClickHouse as one node."""

    def __init__(self, config):
        self.upstream = config.host, config.port
        self.has_upstream = True
        self.sessions = 0

    async def serve(self, reader, writer):
        if not self.has_upstream:
            await reader.read(65536)
            return
        self.sessions += 1
        upstream_reader, upstream_writer = await asyncio.open_connection(*self.upstream)

        async def forward(source, target):
            while data := await source.read(65536):
                target.write(data)
            target.close()

        await asyncio.gather(forward(reader, upstream_writer), forward(upstream_reader, writer))


def _addresses(first, second):
    return {"host": "127.0.0.1", "port": first, "alt_hosts": f"127.0.0.1:{second}"}


async def _data_packets(*blocks, compression=False):
    """Data packets with the given rows. An empty block only describes the columns."""
    conn = ProtoConnection(compression=compression)
    conn.context.server_info = SimpleNamespace(used_revision=constants.CLIENT_REVISION)
    conn.writer = BufferedWriter()
    block_writer = conn.get_block_writer()
    for rows in blocks:
        await conn.writer.write_varint(ServerPacket.DATA)
        await conn.writer.write_str("")
        await block_writer.write(RowOrientedBlock([("n", "UInt64"), ("s", "String")], rows))
    return bytes(conn.writer.buffer)


@pytest.mark.no_clickhouse
async def test_hello_cut_at_any_byte_moves_on_to_the_next_address():
    hello = await server_hello_packet(server_revision=constants.CLIENT_REVISION)
    failures = {}
    async with FakeNode(hello) as backup:
        for cut in range(len(hello)):
            async with FakeNode(hello[:cut], drops_client=True) as primary:
                conn = Connection(**_addresses(primary.port, backup.port))
                try:
                    await conn.connect()
                except Exception as exc:
                    failures[cut] = exc
                finally:
                    await conn.close()
            assert len(primary.sessions) == 1
        assert not failures
        assert len(backup.sessions) == len(hello)


@pytest.mark.no_clickhouse
async def test_peer_closing_on_accept_always_moves_on_to_the_next_address():
    attempts = 40
    hello = await server_hello_packet(server_revision=constants.CLIENT_REVISION)
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(5)

        def close_clients():
            for _ in range(attempts):
                listener.accept()[0].close()

        # From another thread, the close lands at varying points of the client handshake.
        closing = threading.Thread(target=close_clients, daemon=True)
        closing.start()
        async with FakeNode(hello) as backup:
            for _ in range(attempts):
                async with Connection(**_addresses(listener.getsockname()[1], backup.port)):
                    pass
            assert len(backup.sessions) == attempts
        closing.join()


@pytest.mark.no_clickhouse
async def test_host_and_port_name_the_connected_address():
    hello = await server_hello_packet(server_revision=constants.CLIENT_REVISION)
    async with FakeNode(b"", drops_client=True) as primary, FakeNode(hello) as backup:
        conn = Connection(host="localhost", port=primary.port, alt_hosts=f"127.0.0.1:{backup.port}")
        assert (conn.host, conn.port) == ("localhost", primary.port)
        async with conn:
            assert (conn.host, conn.port) == ("127.0.0.1", backup.port)
        assert (conn.host, conn.port) == ("localhost", primary.port)


@pytest.mark.no_clickhouse
async def test_log_names_the_connected_address_only_after_a_failover(caplog):
    caplog.set_level(logging.DEBUG)
    hello = await server_hello_packet(server_revision=constants.CLIENT_REVISION)

    def driver_warnings():
        return [
            record.getMessage()
            for record in caplog.records
            if record.name.startswith("asynch") and record.levelno >= logging.WARNING
        ]

    async with FakeNode(b"", drops_client=True) as down, FakeNode(hello) as healthy:
        url = "clickhouse://reader:s3cret@127.0.0.1"
        async with Connection(f"{url}:{healthy.port}/?alt_hosts=127.0.0.1:{down.port}"):
            assert driver_warnings() == []
        async with Connection(f"{url}:{down.port}/?alt_hosts=127.0.0.1:{healthy.port}"):
            assert driver_warnings() == [
                f"Failed to connect to 127.0.0.1:{down.port}",
                f"Connected to the alternative address 127.0.0.1:{healthy.port}",
            ]
    assert "s3cret" not in caplog.text


@pytest.mark.no_clickhouse
@pytest.mark.parametrize("round_robin, shown", [(0, 0), (1, 1)])
def test_round_robin_warns_once_that_it_is_not_implemented(round_robin, shown):
    script = (
        "from asynch.connection import Connection\n"
        f"for _ in range(3): Connection('clickhouse://127.0.0.1?round_robin={round_robin}')"
    )
    # A new process, because the warning is shown once per process.
    result = subprocess.run(
        [sys.executable, "-W", "always", "-c", script], capture_output=True, text=True, check=True
    )
    # Line 2 of the script is the one that calls Connection().
    assert result.stderr.count("<string>:2: UserWarning: round_robin is not implemented") == shown
    assert result.stderr.count("UserWarning") == shown


@pytest.mark.no_clickhouse
@pytest.mark.parametrize("compression", [False, "lz4"])
async def test_cut_result_is_a_network_error_and_the_query_runs_once(compression):
    hello = await server_hello_packet(server_revision=constants.CLIENT_REVISION)
    rows = [(1, "ab"), (2, "cd")]
    result = await _data_packets([], rows, compression=compression)
    result += bytes([ServerPacket.END_OF_STREAM])

    async def query(first, second):
        # The query opens the connection, so that no Ping comes before it.
        conn = Connection(**_addresses(first.port, second.port), compression=compression)
        try:
            cursor = conn.cursor()
            await cursor.execute(QUERY)
            return await cursor.fetchall()
        finally:
            await conn.close()

    async with FakeNode(hello, result) as backup:
        async with FakeNode(hello, result) as primary:
            assert await query(primary, backup) == rows
        for cut in range(len(result)):
            async with FakeNode(hello, result[:cut], drops_client=True) as primary:
                with pytest.raises(NetworkError):
                    await query(primary, backup)
            assert [session.count(QUERY.encode()) for session in primary.sessions] == [1]
        assert backup.sessions == []


@pytest.mark.no_clickhouse
@pytest.mark.parametrize(
    "ending", [{"drops_client": True}, {"reset_after": 100}], ids=["closed", "reset"]
)
async def test_direct_receive_disconnects_when_the_connection_is_lost(ending):
    hello = await server_hello_packet(server_revision=constants.CLIENT_REVISION)
    # The query is longer than reset_after, the handshake is shorter.
    answers = (hello, b"") if "drops_client" in ending else (hello,)
    async with FakeNode(*answers, **ending) as node:
        conn = ProtoConnection(host="127.0.0.1", port=node.port)
        await conn.connect()
        try:
            await conn.send_query(QUERY)
            with pytest.raises(NetworkError):
                await conn.receive_packet()
            assert not conn.connected
        finally:
            await conn.disconnect()


@pytest.mark.no_clickhouse
async def test_insert_cut_during_the_upload_is_a_network_error_and_is_not_sent_again():
    hello = await server_hello_packet(server_revision=constants.CLIENT_REVISION)
    answers = hello, await _data_packets([])
    rows = [(number, "x" * 32768) for number in range(256)]  # More than the sockets can buffer.
    async with FakeNode(*answers, reset_after=100_000) as primary, FakeNode(*answers) as backup:
        conn = Connection(**_addresses(primary.port, backup.port))
        with pytest.raises(NetworkError):
            await conn.cursor().execute(INSERT, rows)
        assert [session.count(INSERT.encode()) for session in primary.sessions] == [1]
        assert backup.sessions == []


@pytest.mark.no_clickhouse
async def test_error_raised_by_the_inserted_rows_is_not_a_network_error():
    error = ConnectionResetError("the rows come from another service")

    def rows():
        yield 1, "ab"
        raise error

    hello = await server_hello_packet(server_revision=constants.CLIENT_REVISION)
    async with FakeNode(hello, await _data_packets([])) as node:
        conn = Connection(host="127.0.0.1", port=node.port)
        with pytest.raises(OSError) as exc_info:
            await conn.cursor().execute(INSERT, rows())
        assert exc_info.value is error


@pytest.mark.parametrize("outage", ["connection refused", "closed during the handshake"])
async def test_new_connections_leave_the_first_node_only_while_it_is_down(config, outage):
    async def query():
        async with Connection(
            **_addresses(first.port, second.port),
            user=config.user,
            password=config.password,
            database=config.database,
        ) as conn:
            async with conn.cursor() as cursor:
                await cursor.execute("SELECT 1")
                assert await cursor.fetchall() == [(1,)]

    async with Relay(config) as first, Relay(config) as second:
        await query()
        assert (first.sessions, second.sessions) == (1, 0)

        if outage == "connection refused":
            first.stop()
        else:
            first.has_upstream = False
        await query()
        assert (first.sessions, second.sessions) == (1, 1)

        if outage == "connection refused":
            await first.start()
        else:
            first.has_upstream = True
        await query()
        assert (first.sessions, second.sessions) == (2, 1)


async def test_failed_authentication_does_not_try_the_next_address(config):
    async with Relay(config) as first, Relay(config) as second:
        conn = Connection(**_addresses(first.port, second.port), user="nobody", password="wrong")
        with pytest.raises(ServerException) as exc_info:
            await conn.connect()
        assert exc_info.value.code == AUTHENTICATION_FAILED
        assert (first.sessions, second.sessions) == (1, 0)
