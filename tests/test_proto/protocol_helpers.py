from __future__ import annotations

import asyncio
from types import SimpleNamespace

from asynch.errors import NetworkError
from asynch.proto import constants
from asynch.proto.connection import Connection as ProtoConnection
from asynch.proto.protocol import ServerPacket
from asynch.proto.streams.buffered import BufferedReader, BufferedWriter


def make_buffered_reader(payload: bytes) -> BufferedReader:
    stream = asyncio.StreamReader()
    stream.feed_data(payload)
    stream.feed_eof()
    return BufferedReader(stream)


def make_revision_connection(
    revision: int,
    *,
    client_revision: int | None = None,
    settings: dict | None = None,
) -> ProtoConnection:
    conn = ProtoConnection(client_revision=client_revision, settings=settings or {})
    conn.connected = True
    conn.reader = make_buffered_reader(b"")
    conn.writer = BufferedWriter()
    conn.server_info = SimpleNamespace(revision=revision, used_revision=revision)
    conn.context.server_info = conn.server_info
    return conn


async def assert_reader_exhausted(reader: BufferedReader):
    try:
        await reader._refill_buffer()
    except NetworkError:
        return  # Nothing is left before the end of the stream.
    unread = reader.current_buffer_size - reader.position
    raise AssertionError(f"Reader has {unread} unread byte(s)")


async def assert_reader_has_unread(reader: BufferedReader, unread: int):
    await reader._refill_buffer()
    actual = reader.current_buffer_size - reader.position
    if actual != unread:
        raise AssertionError(f"Expected {unread} unread byte(s), got {actual}")


async def server_hello_packet(
    *,
    server_revision: int,
    used_revision: int | None = None,
) -> bytes:
    used_revision = constants.CLIENT_REVISION if used_revision is None else used_revision
    writer = BufferedWriter()
    await writer.write_varint(ServerPacket.HELLO)
    await writer.write_str("ClickHouse")
    await writer.write_varint(24)
    await writer.write_varint(12)
    await writer.write_varint(server_revision)
    if used_revision >= constants.DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL:
        await writer.write_varint(constants.DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION)
    await writer.write_str("UTC")
    await writer.write_str("server")
    await writer.write_varint(1)
    if used_revision >= constants.DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS:
        await writer.write_str("notchunked")
        await writer.write_str("notchunked")
    await writer.write_varint(0)  # password complexity rules size
    await writer.write_uint64(42)  # interserver secret v2 nonce
    if used_revision >= constants.DBMS_MIN_REVISION_WITH_SERVER_SETTINGS:
        await writer.write_str("max_threads")
        await writer.write_uint8(0)
        await writer.write_str("8")
        await writer.write_str("")
    if used_revision >= constants.DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION:
        await writer.write_varint(constants.DBMS_QUERY_PLAN_SERIALIZATION_VERSION)
    if used_revision >= constants.DBMS_MIN_REVISION_WITH_VERSIONED_CLUSTER_FUNCTION_PROTOCOL:
        await writer.write_varint(constants.DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION)
    return bytes(writer.buffer)


def get_writer_bytes(writer: BufferedWriter) -> bytes:
    return bytes(writer.buffer)


def revisions_around(gate: int) -> tuple[int, int]:
    return gate - 1, gate


def latest_revision() -> int:
    return constants.CLIENT_REVISION
