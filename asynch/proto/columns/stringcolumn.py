from array import array
from struct import Struct

from asynch.errors import DataError
from asynch.proto.columns.base import Column
from asynch.proto.streams.buffered import BufferedReader, BufferedWriter
from asynch.proto.utils import compat

_STRING_OFFSET = Struct("<Q")
_OFFSETS_PER_BATCH = 4096
# Match the Native block row limit and ClickHouse's total size-stream payload guard.
_MAX_STRING_OFFSETS = 1_000_000_000
_MAX_STRING_PAYLOAD = 1 << 48


class String(Column):
    ch_type = "String"
    py_types = compat.string_types
    null_value = ""
    read_as_bytes = False

    def __init__(self, *args, string_with_size_stream=False, **kwargs):
        self.string_with_size_stream = string_with_size_stream
        context = kwargs.get("context")
        self.encoding = "utf-8"
        if context is not None:
            self.encoding = context.client_settings["strings_encoding"]
        super().__init__(*args, **kwargs)

    def check_item_for_write(self, item):
        if not isinstance(item, (str, bytes)):
            item.encode()

    async def write_items(self, items):
        prepared = []
        for item in items:
            self.check_item_for_write(item)
            if isinstance(item, str):
                item = item.encode(self.encoding)
            prepared.append(item)
        if self.string_with_size_stream:
            await self._write_size_stream(prepared)
        else:
            await self.writer.write_strings(prepared)

    async def _write_size_stream(self, prepared):
        if len(prepared) > _MAX_STRING_OFFSETS:
            raise DataError("Native String offset count exceeds the limit")
        if sum(map(len, prepared)) > _MAX_STRING_PAYLOAD:
            raise DataError("Native String payload exceeds the limit")

        offset = 0
        offsets = bytearray()
        batch_size = _OFFSETS_PER_BATCH * _STRING_OFFSET.size
        for packet in prepared:
            offset += len(packet)
            offsets.extend(_STRING_OFFSET.pack(offset))
            if len(offsets) == batch_size:
                await self.writer.write_bytes(offsets)
                offsets.clear()
        if offsets:
            await self.writer.write_bytes(offsets)

        chunk_size = self.writer.max_buffer_size
        for packet in prepared:
            if len(packet) <= chunk_size or chunk_size <= 0:
                await self.writer.write_bytes(packet)
            else:
                view = memoryview(packet)
                for start in range(0, len(packet), chunk_size):
                    await self.writer.write_bytes(view[start : start + chunk_size])

    def _decode(self, packet):
        if not self.read_as_bytes:
            try:
                return packet.decode(self.encoding)
            except UnicodeDecodeError:
                pass
        return bytes(packet)

    async def read_items(self, n_items):
        if self.string_with_size_stream:
            return await self._read_size_stream(n_items)
        return tuple(
            [self._decode(await self.reader.read_str(as_bytes=True)) for _ in range(n_items)]
        )

    async def _read_size_stream_bytes(self, size, field):
        try:
            return await self.reader.read_bytes(size)
        except EOFError as exc:
            raise DataError(f"Truncated Native String {field}") from exc

    async def _read_size_stream(self, n_items):
        if not 0 <= n_items <= _MAX_STRING_OFFSETS:
            raise DataError("Native String offset count exceeds the limit")

        # Read and validate all offsets before consuming payload bytes. Keep the lengths
        # packed and grow only as complete offset batches arrive from the peer.
        lengths = array("Q")
        previous = 0
        for start in range(0, n_items, _OFFSETS_PER_BATCH):
            count = min(n_items - start, _OFFSETS_PER_BATCH)
            raw = await self._read_size_stream_bytes(count * _STRING_OFFSET.size, "offsets")
            for (offset,) in _STRING_OFFSET.iter_unpack(raw):
                if offset < previous:
                    raise DataError("Native String offsets decreased")
                if offset > _MAX_STRING_PAYLOAD:
                    raise DataError("Native String payload exceeds the limit")
                lengths.append(offset - previous)
                previous = offset

        # Read one value at a time so a large column does not need a second full payload buffer.
        empty = b"" if self.read_as_bytes else ""
        return tuple(
            [
                self._decode(await self._read_size_stream_bytes(length, "payload"))
                if length
                else empty
                for length in lengths
            ]
        )


class ByteString(String):
    py_types = (bytes,)
    null_value = b""
    read_as_bytes = True

    def check_item_for_write(self, item):
        if not isinstance(item, bytes):
            raise ValueError("bytes object expected")


class FixedString(String):
    ch_type = "FixedString"
    read_as_bytes = False

    def __init__(self, reader: BufferedReader, writer: BufferedWriter, length: int, **kwargs):
        self.length = length
        super().__init__(reader, writer, **kwargs)

    async def write_items(self, items):
        prepared = []
        for item in items:
            self.check_item_for_write(item)
            if isinstance(item, str):
                item = item.encode(self.encoding)
            prepared.append(item)
        await self.writer.write_fixed_strings(prepared, self.length)

    async def read_items(self, n_items):
        ret = []
        for _ in range(n_items):
            packet = await self.reader.read_fixed_str(self.length, as_bytes=True)
            if self.read_as_bytes:
                ret.append(packet)
                continue
            packet = packet.rstrip(b"\x00")
            try:
                ret.append(packet.decode(self.encoding))
            except UnicodeDecodeError:
                ret.append(packet)
        return tuple(ret)


class ByteFixedString(FixedString):
    py_types = (bytearray, bytes)
    null_value = b""
    read_as_bytes = True

    def check_item_for_write(self, item):
        if not isinstance(item, bytes):
            raise ValueError("bytes object expected")


def create_string_column(spec, column_options):
    client_settings = column_options["context"].client_settings
    strings_as_bytes = client_settings["strings_as_bytes"]
    if spec == "String":
        cls = ByteString if strings_as_bytes else String
        return cls(**column_options)
    else:
        length = int(spec[12:-1])
        cls = ByteFixedString if strings_as_bytes else FixedString
        return cls(length=length, **column_options)
