from enum import IntEnum
from struct import Struct, iter_unpack
from struct import error as struct_error

from ...errors import ColumnTypeMismatchException, DataError, StructPackException
from ..streams.buffered import BufferedReader, BufferedWriter


class SerializationKind(IntEnum):
    DEFAULT = 0
    SPARSE = 1
    REPLICATED = 3


# The shorthand tags are not the same as the enum values in an explicit stack.
_SERIALIZATION_TAGS = {
    0: (SerializationKind.DEFAULT,),
    1: (SerializationKind.DEFAULT, SerializationKind.SPARSE),
    4: (SerializationKind.DEFAULT, SerializationKind.REPLICATED),
}
_SPARSE_END_OF_GRANULE = 1 << 62
_INDEX_FORMATS = {1: "<B", 2: "<H", 4: "<I", 8: "<Q"}


async def read_serialization_byte(reader):
    return (await reader.read_bytes(1))[0]


async def _read_serialization_varuint(reader, field):
    result = 0
    for shift in range(0, 64, 7):
        byte = await read_serialization_byte(reader)
        if shift == 63 and byte > 1:
            raise DataError(f"Invalid Native {field} VarUInt")
        result |= (byte & 0x7F) << shift
        if byte < 0x80:
            return result


async def _read_serialization_kinds(reader):
    tag = await read_serialization_byte(reader)
    if tag == 5:
        count = await _read_serialization_varuint(reader, "serialization kind count")
        if not 1 <= count <= 3:
            raise DataError(f"Invalid Native serialization kind count: {count}")
        stack = tuple(await reader.read_bytes(count))
        valid = stack in _SERIALIZATION_TAGS.values() or stack == (
            SerializationKind.DEFAULT,
            SerializationKind.SPARSE,
            SerializationKind.REPLICATED,
        )
        if not valid:
            raise DataError(f"Unsupported Native serialization kind stack: {stack}")
    else:
        if tag not in _SERIALIZATION_TAGS:
            raise DataError(f"Unsupported Native serialization kind tag: {tag}")
        stack = _SERIALIZATION_TAGS[tag]
    return stack[1:]  # The first element is always Default.


class Column:
    ch_type = None
    py_types = None

    check_item = None
    after_read_items = None
    before_write_items = None

    types_check_enabled = False

    null_value = 0

    def __init__(
        self,
        reader: BufferedReader,
        writer: BufferedWriter,
        types_check=False,
        **kwargs,
    ):
        self.writer = writer
        self.reader = reader
        self.nullable = False
        self.types_check_enabled = types_check
        self.serialization_kinds = ()
        self.input_null_as_default = False
        if "context" in kwargs:
            settings = kwargs["context"].client_settings
            self.input_null_as_default = settings.get("input_format_null_as_default", False)

        super().__init__()

    def make_null_struct(self, n_items):
        return Struct(f"<{n_items}B")

    async def _read_nulls_map(self, n_items):
        s = self.make_null_struct(n_items)
        return s.unpack(await self.reader.read_bytes(s.size))

    async def _write_nulls_map(self, items):
        s = self.make_null_struct(len(items))
        items = [x is None for x in items]
        await self.writer.write_bytes(s.pack(*items))

    def check_item_type(self, value):
        if not isinstance(value, self.py_types):
            raise ColumnTypeMismatchException(value)

    def prepare_items(self, items):
        nullable = self.nullable
        null_value = self.null_value
        null_as_default = self.input_null_as_default

        check_item = self.check_item
        if self.types_check_enabled:
            check_item_type = self.check_item_type
        else:
            check_item_type = False

        if (
            not (self.nullable or null_as_default)
            and not check_item_type
            and not check_item
            and not self.before_write_items
        ):
            return items

        nulls_map = [False] * len(items) if self.nullable else None
        for i, x in enumerate(items):
            if x is None:
                if nullable:
                    nulls_map[i] = True
                    x = null_value
                elif null_as_default:
                    x = null_value

            else:
                if check_item_type:
                    check_item_type(x)

                if check_item:
                    check_item(x)

            items[i] = x

        if self.before_write_items:
            self.before_write_items(items, nulls_map=nulls_map)

        return items

    async def write_data(self, items):
        if self.nullable:
            await self._write_nulls_map(items)

        await self._write_data(items)

    async def _write_data(
        self,
        items,
    ):
        prepared = self.prepare_items(items)
        await self.write_items(prepared)

    async def write_items(self, items):
        raise NotImplementedError

    async def read_serialization_kinds(self):
        self.serialization_kinds = await _read_serialization_kinds(self.reader)

    async def read_serialized_data(self, n_items):
        if not self.serialization_kinds:
            return await self.read_data(n_items)
        if not n_items:
            return ()

        try:
            return await self._read_serialized_data(n_items, self.serialization_kinds)
        except (struct_error, OverflowError) as exc:
            kind = SerializationKind(self.serialization_kinds[-1]).name.title()
            raise DataError(f"Invalid Native {kind} payload: {exc}") from exc

    async def _read_serialized_data(self, n_items, kinds):
        if not kinds:
            return await self.read_data(n_items)
        if kinds[-1] == SerializationKind.REPLICATED:
            return await self._read_replicated_data(n_items, kinds[:-1])
        if kinds[-1] == SerializationKind.SPARSE:
            return await self._read_sparse_data(n_items)
        raise DataError(f"Unsupported Native serialization kind: {kinds[-1]}")

    async def _read_replicated_data(self, n_items, nested_kinds):
        row_count = await _read_serialization_varuint(self.reader, "Replicated row count")
        if row_count != n_items:
            raise DataError(f"Native Replicated row count {row_count} does not match {n_items}")

        width = await read_serialization_byte(self.reader)
        if width not in _INDEX_FORMATS:
            raise DataError(f"Invalid Native Replicated index width: {width}")
        raw_indexes = await self.reader.read_bytes(n_items * width)
        # The writer can send a slice of the indexes but always sends all nested values.
        nested_count = await _read_serialization_varuint(self.reader, "Replicated nested row count")
        indexes = [index for (index,) in iter_unpack(_INDEX_FORMATS[width], raw_indexes)]
        if max(indexes) >= nested_count:
            raise DataError("Native Replicated index out of bounds")

        values = await self._read_serialized_data(nested_count, nested_kinds)
        if len(values) != nested_count:
            raise DataError("Native Replicated payload does not match the nested row count")
        return [values[index] for index in indexes]

    async def _read_sparse_data(self, n_items):
        indexes = []
        offset = 0
        while True:
            gap = await _read_serialization_varuint(self.reader, "Sparse offset")
            offset += gap & ~_SPARSE_END_OF_GRANULE
            if gap & _SPARSE_END_OF_GRANULE:
                if offset != n_items:
                    raise DataError(f"Native Sparse row count {offset} does not match {n_items}")
                break
            if offset >= n_items:
                raise DataError(f"Native Sparse offset {offset} exceeds the row count {n_items}")
            indexes.append(offset)
            offset += 1

        if self.nullable:
            # Every present value is non-null; the offsets encode the null map.
            default = None
            items = await self._read_data(len(indexes)) if indexes else ()
        else:
            default = self.null_value
            if self.after_read_items:
                default = self.after_read_items([default])[0]
            items = await self.read_data(len(indexes)) if indexes else ()

        if len(items) != len(indexes):
            raise DataError("Native Sparse payload does not match the number of present values")
        result = [default] * n_items
        for index, value in zip(indexes, items):
            result[index] = value
        return result

    async def read_data(self, n_items):
        nulls_map = await self._read_nulls_map(n_items) if self.nullable else None
        return await self._read_data(n_items, nulls_map=nulls_map)

    async def _read_data(self, n_items, nulls_map=None):
        items = await self.read_items(
            n_items,
        )

        if self.after_read_items:
            return self.after_read_items(items, nulls_map)
        elif nulls_map is not None:
            return tuple((None if is_null else items[i]) for i, is_null in enumerate(nulls_map))
        return items

    async def read_items(self, n_items):
        raise NotImplementedError

    async def read_state_prefix(self):
        pass

    async def write_state_prefix(self):
        pass

    def prepare_state_prefix(self, items):
        pass


class FormatColumn(Column):
    """
    Uses struct.pack for bulk items writing.
    """

    format = None

    def make_struct(self, n_items):
        return Struct(f"<{n_items}{self.format}")

    async def write_items(
        self,
        items,
    ):
        s = self.make_struct(len(items))
        try:
            await self.writer.write_bytes(s.pack(*items))

        except struct_error as e:
            raise StructPackException(e)

    async def read_items(
        self,
        n_items,
    ):
        s = self.make_struct(n_items)
        unpack_data = s.unpack(await self.reader.read_bytes(s.size))
        return unpack_data


# How to write new column?
# - Check ClickHouse documentation for column
# - Wireshark and tcpdump are your friends.
# - Use `clickhouse-client --compression 0` to see what's going on data
#   transmission.
# - Check for similar existing columns and tests.
# - Use `FormatColumn` for columns that use "simple" types under the hood.
# - Some columns have before_write and after_read hooks.
#   Use them to convert items in column into "simple" types.
