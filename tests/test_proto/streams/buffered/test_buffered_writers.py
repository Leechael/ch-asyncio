from unittest.mock import AsyncMock

import pytest

from asynch.errors import NetworkError
from asynch.proto.streams.buffered import BufferedWriter


@pytest.mark.asyncio
async def test_BufferedWriter_overflow(mocker):
    writer = mocker.Mock()
    writer.drain = AsyncMock()
    b_writer = BufferedWriter(writer, 1)

    await b_writer.write_bytes(b"1234")

    writer.write.assert_called_with(b"1234")
    writer.drain.assert_awaited_once()
    assert b_writer.position == 0
    assert len(b_writer.buffer) == 0


@pytest.mark.no_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "closed, message, expected",
    [
        (
            True,
            "unable to perform operation on <TCPTransport closed=True reading=False 0x7f>; "
            "the handler is closed",
            NetworkError,
        ),
        (False, "Event loop is closed", RuntimeError),
    ],
)
async def test_only_a_closed_transport_turns_a_runtime_error_into_a_network_error(
    mocker, closed, message, expected
):
    writer = mocker.Mock()
    writer.write.side_effect = RuntimeError(message)
    writer.is_closing.return_value = closed
    b_writer = BufferedWriter(writer)

    with pytest.raises((NetworkError, RuntimeError)) as exc_info:
        await b_writer.flush()

    assert exc_info.type is expected


@pytest.mark.asyncio
async def test_ByfferedWriter_write_fixed_strings(mocker):
    writer = mocker.Mock()
    writer.drain = AsyncMock()

    b_writer = BufferedWriter(writer, 1024)

    await b_writer.write_fixed_strings(["", "12", b"12"], 2)

    assert b_writer.buffer == b"\x00\x001212"
