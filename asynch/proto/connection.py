import asyncio
import logging
import os
import re
import socket
import ssl
import warnings
from collections.abc import AsyncGenerator
from functools import lru_cache
from sys import platform
from time import perf_counter, time
from types import GeneratorType
from typing import Any, Callable, Iterable, Iterator, Mapping, NamedTuple, Optional, Union
from urllib.parse import urlparse
from uuid import UUID
from weakref import ReferenceType, ref

from asynch.errors import (
    ErrorCode,
    InterfaceError,
    NetworkError,
    OperationalError,
    PartiallyConsumedQueryError,
    ProgrammingError,
    ServerException,
    SocketTimeoutError,
    UnexpectedPacketFromServerError,
    UnknownPacketFromServerError,
    server_exception_for,
)
from asynch.proto import constants
from asynch.proto.block import (
    BaseBlock,
    BlockStreamProfileInfo,
    ColumnOrientedBlock,
    RowOrientedBlock,
)
from asynch.proto.compression import get_compressor_cls
from asynch.proto.context import Context, ExecuteContext
from asynch.proto.cs import ClientInfo, QueryKind, ServerInfo
from asynch.proto.models.enums import ClickhouseScheme, CompressionAlgorithm
from asynch.proto.progress import Progress
from asynch.proto.protocol import ClientPacket, Compression, ServerPacket
from asynch.proto.result import (
    IterQueryResult,
    ProgressQueryResult,
    QueryInfo,
    QueryResult,
)
from asynch.proto.settings import SettingsFlags, write_settings
from asynch.proto.streams.block import BlockReader, BlockWriter
from asynch.proto.streams.buffered import (
    BufferedReader,
    BufferedWriter,
    CompressedBufferedReader,
    ReaderMetrics,
)
from asynch.proto.utils.escape import escape_params
from asynch.proto.utils.helpers import chunks, column_chunks

logger = logging.getLogger(__name__)
metrics_logger = logging.getLogger("asynch.metrics")

METRICS_ENV = "ASYNCH_METRICS"
SUBSTITUTE_PARAMS_STYLE_ENV = "ASYNCH_SUBSTITUTE_PARAMS_STYLE"
SUBSTITUTE_PARAMS_STYLE_FORMAT = "format"
SUBSTITUTE_PARAMS_STYLE_PYFORMAT = "pyformat"
_SUBSTITUTE_PARAMS_STYLE_ALIASES = {
    "brace": SUBSTITUTE_PARAMS_STYLE_FORMAT,
    "braces": SUBSTITUTE_PARAMS_STYLE_FORMAT,
    "format": SUBSTITUTE_PARAMS_STYLE_FORMAT,
    "legacy": SUBSTITUTE_PARAMS_STYLE_PYFORMAT,
    "percent": SUBSTITUTE_PARAMS_STYLE_PYFORMAT,
    "pyformat": SUBSTITUTE_PARAMS_STYLE_PYFORMAT,
}
_METRICS_TRUE_VALUES = {"1", "true", "on"}

TYPED_DATETIME_ENV = "ASYNCH_TYPED_DATETIME_LITERALS"
_TYPED_DATETIME_FALSE_VALUES = {"0", "false", "off"}

_PROTOCOL_AND_TRANSPORT_ERROR_CODES = {
    ErrorCode.CANNOT_READ_FROM_SOCKET,
    ErrorCode.CANNOT_WRITE_TO_SOCKET,
    ErrorCode.UNKNOWN_PACKET_FROM_CLIENT,
    ErrorCode.UNKNOWN_PACKET_FROM_SERVER,
    ErrorCode.UNEXPECTED_PACKET_FROM_CLIENT,
    ErrorCode.UNEXPECTED_PACKET_FROM_SERVER,
    ErrorCode.SOCKET_TIMEOUT,
    ErrorCode.NETWORK_ERROR,
}


def resolve_metrics_enabled(metrics: Optional[bool]) -> bool:
    if metrics is not None:
        return metrics
    return os.environ.get(METRICS_ENV, "").lower() in _METRICS_TRUE_VALUES


def resolve_typed_datetime_literals(typed_datetime_literals: Optional[bool]) -> bool:
    """Resolve the typed datetime literal switch, which is on unless turned off."""

    if typed_datetime_literals is not None:
        return typed_datetime_literals
    return os.environ.get(TYPED_DATETIME_ENV, "").lower() not in _TYPED_DATETIME_FALSE_VALUES


_SQL_NOISE_RE = re.compile(
    r"""
      --[^\n]*          # line comment
    | \#[^\n]*          # line comment, ClickHouse also accepts # and #!
    | /\*.*?\*/         # block comment
    | '(?:\\.|[^'\\])*' # single quoted literal
    | "(?:\\.|[^"\\])*" # double quoted identifier
    | `(?:[^`])*`       # backtick quoted identifier
    | \$[A-Za-z_]*\$.*?\$[A-Za-z_]*\$  # heredoc
    """,
    re.VERBOSE | re.DOTALL,
)
# Whichever of these comes first decides where an INSERT takes its rows from.
# VALUES or FORMAT first means the rows arrive as a payload; anything else means
# a query feeds the insert, and a VALUES later in the statement is a table
# function or part of that query rather than a payload of its own.
_INSERT_SOURCE_RE = re.compile(r"\b(VALUES|SELECT|WITH|FROM|FORMAT)\b", re.IGNORECASE)


def _blank_bracketed(text: str) -> str:
    """Blank out everything inside brackets, keeping the text's length.

    ClickHouse accepts several of the source keywords as ordinary identifiers,
    so a column list like ``(format, ts)`` would otherwise answer a question it
    has no business answering. Nothing that decides where an INSERT takes its
    rows from lives inside brackets.
    """

    out = []
    depth = 0
    for char in text:
        if char == "(":
            depth += 1
            out.append(" ")
        elif char == ")":
            depth = max(0, depth - 1)
            out.append(" ")
        else:
            out.append(" " if depth else char)
    return "".join(out)


def has_data_section(query: str) -> bool:
    """Whether the statement carries its rows as a payload rather than a query.

    A VALUES section parses its rows with the input format rather than the
    expression evaluator, and servers before 25.4 refuse a typed datetime
    literal there whatever ``date_time_input_format`` says, so substitution
    falls back to a bare string for those statements.

    ``FORMAT`` counts the same way. ``FORMAT Values`` reaches the very same
    parser under another spelling, and every other format takes data in its own
    syntax, where a SQL function call has no meaning at all.

    Comments, quoted text, heredocs and bracketed groups are blanked out first.
    None of them says anything about where the rows come from, and reading a
    word out of one either drops the sub-second part of an ordinary filter or
    puts a typed literal into a real VALUES section.

    What remains is decided by which source keyword comes first, not by whether
    VALUES appears at all, so ``INSERT INTO dst SELECT * FROM values(...)`` is
    read as the query it is rather than as a data section.
    """

    bare = _SQL_NOISE_RE.sub(" ", query)
    if not bare.lstrip()[:6].upper().startswith("INSERT"):
        return False
    source = _INSERT_SOURCE_RE.search(_blank_bracketed(bare))
    return source is not None and source.group(1).upper() in {"VALUES", "FORMAT"}


_VALUES_PLACEHOLDER_TAIL = r"""
    \s*\(
        \s*
        (?:
            (?:%\([^)]+\)s|%s|:[A-Za-z_][A-Za-z0-9_]*|:\d+|\?)
            \s*
            (?:,\s*(?:%\([^)]+\)s|%s|:[A-Za-z_][A-Za-z0-9_]*|:\d+|\?)\s*)*
        )
    \)
    \s*;?\s*\Z
    """
_VALUES_PLACEHOLDER_RE = re.compile(_VALUES_PLACEHOLDER_TAIL, re.VERBOSE)
_INSERT_VALUES_PLACEHOLDER_RE = re.compile(
    r"\A(?P<prefix>\s*INSERT\b.*\bVALUES)" + _VALUES_PLACEHOLDER_TAIL,
    re.IGNORECASE | re.VERBOSE | re.DOTALL,
)


_RETURNING_RE = re.compile(r"\bRETURNING\b", re.IGNORECASE)
_SQL_TOKEN_RE = re.compile(
    r"""
    (?P<line> (?:--|//|\#(?=[ !]))[^\n]*)
    | (?P<comment> /\*)
    | '(?:\\.|''|[^'\\])*'
    | "(?:\\.|""|[^"\\])*"
    | `(?:\\.|``|[^`\\])*`
    | (?P<heredoc> \$[A-Za-z0-9_]*\$).*?(?P=heredoc)
    | [A-Za-z_][A-Za-z_0-9$]*
    | \S
    """,
    re.VERBOSE | re.DOTALL,
)
_SQL_COMMENT_RE = re.compile(r"/\*|\*/")
_NATIVE_FORMAT_NAME_RE = re.compile(r'(?:Native|"Native"|`Native`)\s*\Z', re.IGNORECASE)
_SQL_BRACKETS = {"(": ")", "[": "]", "{": "}"}


class _SQLToken(NamedTuple):
    value: str
    start: int
    end: int


def _sql_tokens(query: str, pos: int = 0) -> Iterator[_SQLToken]:
    while token := _SQL_TOKEN_RE.search(query, pos):
        pos = token.end()
        if token.lastgroup == "comment":
            depth = 1
            for delim in _SQL_COMMENT_RE.finditer(query, pos):
                depth += 1 if delim.group() == "/*" else -1
                if depth == 0:
                    pos = delim.end()
                    break
            else:
                return
        elif token.lastgroup != "line":
            yield _SQLToken(token.group().upper(), token.start(), pos)


def _insert_header_tokens(query: str) -> Iterator[_SQLToken]:
    """Yield outer tokens, treating each bracketed expression as one token."""
    brackets: list[str] = []
    first = None
    for token in _sql_tokens(query):
        if token.value in _SQL_BRACKETS:
            if not brackets:
                first = token
            brackets.append(_SQL_BRACKETS[token.value])
        elif brackets:
            if token.value == brackets[-1]:
                brackets.pop()
                if not brackets and first is not None:
                    yield _SQLToken(first.value, first.start, token.end)
        else:
            yield token


def _input_call_position(query: str, start: int, end: Optional[int] = None) -> Optional[int]:
    previous = ""
    for token in _sql_tokens(query, start):
        if end is not None and token.start >= end:
            break
        if previous in {"INPUT", "`INPUT`", '"INPUT"'} and token.value == "(":
            return token.start
        previous = token.value
    return None


def _has_native_input_format(query: str, tokens: Iterator[_SQLToken], after: int) -> bool:
    # FORMAT can also be a SELECT column or alias. Require the final two SQL
    # tokens, and reject text payloads without lexing them as SQL.
    name = _NATIVE_FORMAT_NAME_RE.search(query, max(0, len(query.rstrip()) - 8))
    if name is None:
        return False
    previous = None
    for token in tokens:
        if token.start >= name.start():
            return (
                token.start == name.start()
                and previous is not None
                and previous.value == "FORMAT"
                and previous.start > after
            )
        previous = token
    return False


def _insert_returning_query(query: str, *, batch: bool = False) -> Optional[tuple[bool, str]]:
    """Identify a RETURNING clause in the INSERT header, not in its payload or SELECT."""
    if not _RETURNING_RE.search(query):
        return None
    tokens = _insert_header_tokens(query)
    token = next(tokens, None)
    with_end = None
    if token is not None and token.value == "WITH":
        for following in tokens:
            if token.value == "INSERT" and following.value == "INTO":
                with_end = token.start
                break
            token = following
        else:
            return None
    else:
        into = next(tokens, None)
        if token is None or token.value != "INSERT" or into is None or into.value != "INTO":
            return None

    target = next(tokens, None)
    if target is not None and target.value == "TABLE":
        target = next(tokens, None)
    if target is None:
        return None
    table_function = target.value == "FUNCTION"
    if table_function:
        target = next(tokens, None)
    token = next(tokens, None)
    if token is not None and token.value == ".":
        target = next(tokens, None)
        token = next(tokens, None)
    if target is None:
        return None
    if table_function:
        if token is None or token.value != "(":
            return None
        token = next(tokens, None)
        if token is not None and token.value == "PARTITION":
            token = next(
                (
                    item
                    for item in tokens
                    if item.value in {"RETURNING", "SELECT", "VALUES", "FORMAT", "WITH", "FROM"}
                ),
                None,
            )
    if token is not None and token.value == "(":
        token = next(tokens, None)  # Optional list of target columns.
    if token is None or token.value != "RETURNING":
        return None
    clause = next(tokens, None)
    if clause is None or clause.value != "(":
        return None  # Let ClickHouse report the syntax error.

    source = next(tokens, None)
    if source is not None and source.value == "SETTINGS":
        previous = ","
        for item in tokens:
            if previous not in {"=", ","} and item.value in {
                "VALUES",
                "FORMAT",
                "SELECT",
                "WITH",
                "FROM",
                "(",
            }:
                source = item
                break
            previous = item.value
    if source is None:
        return False, query
    if source.value == "VALUES":
        if batch and _VALUES_PLACEHOLDER_RE.match(query, source.end):
            return True, query[: source.end]
        remaining = _sql_tokens(query, source.end)
        first_tail = next(remaining, None)
        return first_tail is None or (
            first_tail.value == ";" and next(remaining, None) is None
        ), query
    if source.value == "FORMAT":
        name = next(tokens, None)
        return name is not None and not query[name.end :].strip(), query
    if source.value == "FROM":
        first = next(tokens, None)
        if first is not None and first.value == "INFILE":
            raise ProgrammingError(
                "INSERT RETURNING FROM INFILE is not supported; pass separate data instead"
            )
    if source.value in {"SELECT", "WITH", "FROM", "("}:
        input_position = _input_call_position(query, source.start)
        if input_position is None and with_end is not None:
            # ParserInsertQuery attaches a leading WITH expression list to the source SELECT.
            input_position = _input_call_position(query, 0, with_end)
        if input_position is not None:
            if not _has_native_input_format(query, tokens, input_position):
                raise ProgrammingError(
                    "INSERT RETURNING with input() requires separate data and a trailing FORMAT Native"
                )
            return True, query
    return False, query


def _prepare_insert_returning(query: str, has_data: bool) -> tuple[str, bool]:
    returning = _insert_returning_query(query, batch=has_data)
    if returning is None:
        return query, False
    upload, query = returning
    if upload and not has_data:
        raise ProgrammingError(
            "INSERT RETURNING needs separate data; pass an empty list for zero rows"
        )
    if has_data and not upload:
        raise ProgrammingError(
            "Cannot pass separate data to INSERT RETURNING with inline data or SELECT"
        )
    return query, upload


@lru_cache(maxsize=None)  # Python shows a warning again after any catch_warnings() block.
def _warn_round_robin_not_implemented() -> None:
    # Skips this function and both constructors, to name the line that calls
    # asynch.connection.Connection().
    warnings.warn(
        "round_robin is not implemented: addresses are tried in the configured order",
        stacklevel=4,
    )


class QueryProcessingStage:
    """Determines till which state SELECT query should be executed."""

    FETCH_COLUMNS = 0
    WITH_MERGEABLE_STATE = 1
    COMPLETE = 2


class Packet:
    def __init__(self):
        self.type = None
        self.block = None
        self.exception = None
        self.progress = None
        self.profile_info = None
        self.multistring_message = None
        self.part_uuids = None
        self.read_task_request = False


class Connection:
    log_priorities = (
        "Unknown",
        "Fatal",
        "Critical",
        "Error",
        "Warning",
        "Notice",
        "Information",
        "Debug",
        "Trace",
    )

    def __init__(  # nosec:B107
        self,
        user: str = constants.DEFAULT_USER,
        password: str = constants.DEFAULT_PASSWORD,
        host: str = constants.DEFAULT_HOST,
        port: int = constants.DEFAULT_PORT,
        database: str = constants.DEFAULT_DATABASE,
        client_name: str = constants.CLIENT_NAME,
        connect_timeout: int = constants.DBMS_DEFAULT_CONNECT_TIMEOUT_SEC,
        send_receive_timeout: int = constants.DBMS_DEFAULT_TIMEOUT_SEC,
        sync_request_timeout: int = constants.DBMS_DEFAULT_SYNC_REQUEST_TIMEOUT_SEC,
        compress_block_size: int = constants.DEFAULT_COMPRESS_BLOCK_SIZE,
        compression: Union[bool, str] = False,
        secure: bool = False,
        # Secure socket parameters.
        verify: bool = True,
        ssl_version=None,
        ca_certs=None,
        ciphers=None,
        keyfile=None,
        keypass=None,
        certfile=None,
        check_hostname=True,
        server_hostname=None,
        alt_hosts: str = None,
        round_robin=False,
        tcp_keepalive=False,
        client_revision=None,
        disable_reconnect=False,
        stack_track=False,
        settings_is_important=False,
        metrics: Optional[bool] = None,
        buffer_size: Optional[int] = None,
        typed_datetime_literals: Optional[bool] = None,
        **kwargs,
    ):
        self.stack_track = stack_track
        self.typed_datetime_literals = resolve_typed_datetime_literals(typed_datetime_literals)
        self.metrics_enabled = self._resolve_metrics_enabled(metrics)
        self.buffer_size = self._resolve_buffer_size(buffer_size)
        self._metrics_query_sent_at = None
        if secure:
            default_port = constants.DEFAULT_SECURE_PORT
        else:
            default_port = constants.DEFAULT_PORT
        self.hosts = [(host, port or default_port)]
        if alt_hosts:
            for host in alt_hosts.split(","):
                url = urlparse(f"{ClickhouseScheme.clickhouse}://" + host)
                self.hosts.append((url.hostname, url.port or default_port))
        self.database = database
        self.host = None
        self.port = None
        self.user = user
        self.password = password
        self.client_name = constants.DBMS_NAME + " " + client_name
        self.client_revision = min(
            client_revision or constants.CLIENT_REVISION, constants.CLIENT_REVISION
        )
        self.connect_timeout = connect_timeout
        self.send_receive_timeout = send_receive_timeout
        self.sync_request_timeout = sync_request_timeout
        self.settings_is_important = settings_is_important
        self.round_robin = round_robin
        if round_robin:
            _warn_round_robin_not_implemented()
        self.tcp_keepalive = tcp_keepalive
        self.disable_reconnect = disable_reconnect
        self._lock = asyncio.Lock()
        self._connect_attempt: Optional[asyncio.Task] = None
        # Event loop this connection's streams belong to. Set on connect,
        # cleared on reset; force_connect uses it to detect cross-loop reuse.
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self.secure_socket = secure
        self.verify = verify
        self.check_hostname = check_hostname if verify else False
        self.server_hostname = server_hostname

        ssl_options = {}
        if ssl_version is not None:
            ssl_options["ssl_version"] = ssl_version
        if ca_certs is not None:
            ssl_options["ca_certs"] = ca_certs
        if ciphers is not None:
            ssl_options["ciphers"] = ciphers
        if keyfile is not None:
            ssl_options["keyfile"] = keyfile
        if keypass is not None:
            ssl_options["keypass"] = keypass
        if certfile is not None:
            ssl_options["certfile"] = certfile
        self.ssl_options = ssl_options
        # Use LZ4 compression by default.
        if compression is True:
            compression = CompressionAlgorithm.lz4

        if compression is False:
            self.compression = Compression.DISABLED
            self.compressor_cls = None
            self.compress_block_size = None
        else:
            self.compression = Compression.ENABLED
            self.compressor_cls = get_compressor_cls(compression)
            self.compress_block_size = compress_block_size
        self.connected: Optional[bool] = None
        self.reader: Optional[BufferedReader] = None
        self.writer: Optional[BufferedWriter] = None
        self.server_info: Optional[ServerInfo] = None
        self.context = Context()
        # Block writer/reader
        self.block_reader: Optional[BlockReader] = None
        self.block_writer: Optional[BlockWriter] = None
        self.block_reader_raw: Optional[BlockReader] = None
        self.is_query_executing = False
        self._query_error_at_boundary: Optional[ReferenceType] = None
        self._query_for_database_tracking: Optional[str] = None
        self._cancel_target: Optional[tuple[object]] = None
        self.client_trace_context = None

        self.settings = kwargs.pop("settings", {}).copy()
        self.client_settings = {
            "insert_block_size": int(
                self.settings.pop(
                    "insert_block_size",
                    constants.DEFAULT_INSERT_BLOCK_SIZE,
                )
            ),
            "strings_as_bytes": self.settings.pop("strings_as_bytes", False),
            "strings_encoding": self.settings.pop("strings_encoding", constants.STRINGS_ENCODING),
            "use_numpy": self.settings.pop("use_numpy", False),
            "opentelemetry_traceparent": self.settings.pop("opentelemetry_traceparent", None),
            "opentelemetry_tracestate": self.settings.pop("opentelemetry_tracestate", ""),
            "quota_key": self.settings.pop("quota_key", ""),
            "input_format_null_as_default": self.settings.pop(
                "input_format_null_as_default", False
            ),
            "namedtuple_as_json": self.settings.pop("namedtuple_as_json", True),
            "server_side_params": self.settings.pop("server_side_params", False),
            "datetime_as_utc": self.settings.pop("datetime_as_utc", False),
        }
        self.last_query: Optional[QueryInfo] = None
        self.available_client_settings = (
            "insert_block_size",  # TODO: rename to max_insert_block_size
            "strings_as_bytes",
            "strings_encoding",
            "use_numpy",
            "opentelemetry_traceparent",
            "opentelemetry_tracestate",
            "quota_key",
            "input_format_null_as_default",
            "namedtuple_as_json",
            "server_side_params",
            "datetime_as_utc",
        )
        self.context.settings = self.settings
        self.context.client_settings = self.client_settings

    @staticmethod
    def _resolve_metrics_enabled(metrics: Optional[bool]) -> bool:
        return resolve_metrics_enabled(metrics)

    @staticmethod
    def _resolve_buffer_size(buffer_size: Optional[int]) -> int:
        if buffer_size is None:
            buffer_size = os.environ.get(constants.BUFFER_SIZE_ENV, constants.BUFFER_SIZE)
        if isinstance(buffer_size, bool):
            raise ValueError("buffer_size must be a positive integer")
        try:
            buffer_size = int(buffer_size)
        except (TypeError, ValueError) as exc:
            raise ValueError("buffer_size must be a positive integer") from exc
        if buffer_size <= 0:
            raise ValueError("buffer_size must be a positive integer")
        return buffer_size

    def reset_last_query(self):
        self.last_query = None

    def _finalize_failed_last_query(self, exc: Optional[BaseException]) -> None:
        if self._is_reusable_query_error(exc):
            last_query = self.last_query
            if last_query is not None and last_query.profile_events:
                return
        self.reset_last_query()

    def get_block_reader(self):
        if self.compression:
            from asynch.proto.streams.compressed import CompressedBlockReader

            return CompressedBlockReader(
                self.reader,
                self.writer,
                self.context,
                self.buffer_size,
            )
        else:
            from asynch.proto.streams.block import BlockReader

            return BlockReader(self.reader, self.writer, self.context)

    def get_block_writer(self):
        if self.compression:
            compressor = self.compressor_cls(BufferedWriter())
            from .streams.compressed import CompressedBlockWriter

            return CompressedBlockWriter(
                self.reader,
                self.writer,
                self.context,
                compressor,
                self.compress_block_size,
                self.buffer_size,
            )
        else:
            from .streams.block import BlockWriter

            return BlockWriter(self.reader, self.writer, self.context)

    async def send_hello(self):
        await self.writer.write_varint(ClientPacket.HELLO)
        await self.writer.write_str(self.client_name)
        await self.writer.write_varint(constants.CLIENT_VERSION_MAJOR)
        await self.writer.write_varint(constants.CLIENT_VERSION_MINOR)
        await self.writer.write_varint(self.client_revision)
        await self.writer.write_str(self.database)
        await self.writer.write_str(self.user)
        await self.writer.write_str(self.password)
        await self.writer.flush()

    def get_server(self):
        return f"{self.host}:{self.port}"

    def unexpected_packet_message(self, expected, packet_type):
        packet_type = ServerPacket.to_str(packet_type)

        return "Unexpected packet from server {} (expected {}, got {})".format(
            self.get_server(), expected, packet_type
        )

    async def receive_hello(self):
        packet_type = await self.reader.read_varint()
        if packet_type == ServerPacket.HELLO:
            server_name = await self.reader.read_str()
            server_version_major = await self.reader.read_varint()
            server_version_minor = await self.reader.read_varint()
            server_revision = await self.reader.read_varint()
            used_revision = min(self.client_revision, server_revision)

            if (
                used_revision
                >= constants.DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL
            ):
                await self.reader.read_varint()

            server_timezone = None
            if used_revision >= constants.DBMS_MIN_REVISION_WITH_SERVER_TIMEZONE:
                server_timezone = await self.reader.read_str()

            server_display_name = ""
            if used_revision >= constants.DBMS_MIN_REVISION_WITH_SERVER_DISPLAY_NAME:
                server_display_name = await self.reader.read_str()

            server_version_patch = server_revision
            if used_revision >= constants.DBMS_MIN_REVISION_WITH_VERSION_PATCH:
                server_version_patch = await self.reader.read_varint()

            if used_revision >= constants.DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS:
                await self.reader.read_str()
                await self.reader.read_str()

            if used_revision >= constants.DBMS_MIN_PROTOCOL_VERSION_WITH_PASSWORD_COMPLEXITY_RULES:
                rules_size = await self.reader.read_varint()
                for _ in range(rules_size):
                    await self.reader.read_str()  # pattern
                    await self.reader.read_str()  # exception_message

            if used_revision >= constants.DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2:
                await self.reader.read_uint64()

            if used_revision >= constants.DBMS_MIN_REVISION_WITH_SERVER_SETTINGS:
                while True:
                    setting_name = await self.reader.read_str()
                    if not setting_name:
                        break
                    await self.reader.read_uint8()
                    await self.reader.read_str()

            if used_revision >= constants.DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION:
                await self.reader.read_varint()

            if (
                used_revision
                >= constants.DBMS_MIN_REVISION_WITH_VERSIONED_CLUSTER_FUNCTION_PROTOCOL
            ):
                await self.reader.read_varint()

            self.server_info = ServerInfo(
                server_name,
                server_version_major,
                server_version_minor,
                server_version_patch,
                server_revision,
                server_timezone,
                server_display_name,
                used_revision,
            )
            self.context.server_info = self.server_info

            logger.debug(
                "Connected to %s server version %s.%s.%s, revision: %s, used revision: %s",
                server_name,
                server_version_major,
                server_version_minor,
                server_version_patch,
                server_revision,
                used_revision,
            )
        elif packet_type == ServerPacket.EXCEPTION:
            raise await self.read_exception()
        else:
            # Managed handshakes abort without waiting for an invalid peer to close.
            if self._connect_attempt is not asyncio.current_task():
                await self.disconnect()
            message = self.unexpected_packet_message("Hello or Exception", packet_type)
            raise UnexpectedPacketFromServerError(message)

    def _get_ssl_context(self):
        if not self.secure_socket:
            return None
        ssl_version = self.ssl_options.get("ssl_version", ssl.PROTOCOL_TLS_CLIENT)
        try:
            ssl_ctx = ssl.SSLContext(ssl_version)
        except ValueError:
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore",
                    "ssl.OP_NO_SSL\\*/ssl.OP_NO_TLS\\* options are deprecated",
                    DeprecationWarning,
                )
                ssl_ctx.options |= ssl_version
        ssl_ctx.check_hostname = self.check_hostname
        ca_certs = self.ssl_options.get("ca_certs")
        if ca_certs:
            ssl_ctx.load_verify_locations(ca_certs)
        elif self.verify:
            ssl_ctx.load_default_certs(ssl.Purpose.SERVER_AUTH)
        ciphers = self.ssl_options.get("ciphers")
        if ciphers:
            ssl_ctx.set_ciphers(ciphers)
        if self.verify:
            ssl_ctx.verify_mode = ssl.CERT_REQUIRED
        else:
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl.CERT_NONE
        if "certfile" in self.ssl_options:
            ssl_ctx.load_cert_chain(
                self.ssl_options["certfile"],
                keyfile=self.ssl_options.get("keyfile"),
                password=self.ssl_options.get("keypass"),
            )
        return ssl_ctx

    def _set_keepalive(self, sock):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)

        if not isinstance(self.tcp_keepalive, tuple):
            return

        idle_time_sec, interval_sec, probes = self.tcp_keepalive
        if platform == "linux" or platform == "win32":
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, idle_time_sec)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, interval_sec)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, probes)
        elif platform == "darwin":
            tcp_keepalive = 0x10
            sock.setsockopt(socket.IPPROTO_TCP, tcp_keepalive, interval_sec)

    def _check_ping_ready(self) -> None:
        owner = self._loop
        if owner is not None and owner is not asyncio.get_running_loop():
            if not owner.is_closed():
                raise InterfaceError("Cannot ping a connection owned by another event loop")
            self._connect_attempt = None
            self.reset_state()
            raise NetworkError("Cannot ping a connection whose event loop is closed")
        if self.is_query_executing:
            raise PartiallyConsumedQueryError()
        if not self.connected or owner is None:
            raise NetworkError("Cannot ping a connection that is not ready")

    async def check_ping(self) -> None:
        """Check an existing session without opening or replacing it."""
        self._check_ping_ready()
        writer = self.writer
        self._refresh_lock_for_running_loop()
        async with self._lock:
            self._check_ping_ready()
            if self.writer is not writer:
                raise NetworkError("Connection changed before Ping")
            try:
                await self._ping_transport()
            except UnexpectedPacketFromServerError as exc:
                raise NetworkError(exc.message) from exc

    async def ping(self) -> bool:
        """Probe for query setup, which already holds the connection lock."""
        if self.is_query_executing:
            logger.debug("Cannot ping %s while a query is executing", self)
            return False
        try:
            await self._ping_transport()
        except (NetworkError, SocketTimeoutError) as exc:
            logger.debug("Ping failed", exc_info=exc)
            return False
        return True

    async def _ping_transport(self) -> None:
        reader, writer = self.reader, self.writer
        if not self.connected or reader is None or writer is None:
            raise NetworkError("Cannot ping a connection that is not ready")

        def check_transport():
            if self.writer is not writer:
                raise NetworkError("Connection changed during Ping")

        async def exchange_ping():
            check_transport()
            await writer.write_varint(ClientPacket.PING)
            check_transport()
            await writer.flush()
            while True:
                check_transport()
                packet_type = await reader.read_varint()
                if packet_type != ServerPacket.PROGRESS:
                    return packet_type
                check_transport()
                await self.receive_progress()

        exchange = None
        succeeded = False
        try:
            read_error = reader.reader.exception()
            if read_error is not None:
                raise read_error
            if reader.reader.at_eof():
                raise EOFError("Socket reached EOF before Ping")
            if writer.writer is None or writer.writer.is_closing():
                raise ConnectionError("Socket is closed before Ping")
            if self.sync_request_timeout is not None and self.sync_request_timeout <= 0:
                raise asyncio.TimeoutError

            exchange = asyncio.create_task(exchange_ping())
            # wait_for() can swallow caller cancellation when Pong arrives in
            # the same loop turn on older Python versions.
            done, _ = await asyncio.wait((exchange,), timeout=self.sync_request_timeout)
            if not done:
                raise asyncio.TimeoutError
            packet_type = exchange.result()
            check_transport()
            if packet_type != ServerPacket.PONG:
                msg = self.unexpected_packet_message("Pong", packet_type)
                raise UnexpectedPacketFromServerError(msg)
            succeeded = True
        except asyncio.TimeoutError as exc:
            raise SocketTimeoutError("Socket timed out during Ping") from exc
        except (EOFError, OSError, OperationalError, IndexError) as exc:
            if isinstance(exc, (NetworkError, SocketTimeoutError)):
                raise
            raise NetworkError(f"Ping failed: {exc}") from exc
        except RuntimeError as exc:
            # uvloop reports writes to a closed transport as RuntimeError.
            if "TCPTransport closed=True" not in str(exc):
                raise
            raise NetworkError(f"Ping failed: {exc}") from exc
        finally:
            if not succeeded and self.writer is writer:
                self.terminate()
            if exchange is not None:
                if not exchange.done():
                    exchange.cancel()
                    await asyncio.gather(exchange, return_exceptions=True)
                elif not exchange.cancelled():
                    exchange.exception()

    async def receive_data(self, raw=False, metrics_baseline=None):
        revision = self.server_info.used_revision
        block_reader = self.block_reader_raw if raw else self.block_reader
        client_timings = self.last_query.client_timings if self.last_query is not None else None
        if client_timings is None:
            if revision >= constants.DBMS_MIN_REVISION_WITH_TEMPORARY_TABLES:
                await self.reader.read_str()
            return await block_reader.read()

        reader_metrics = self.reader.metrics
        if metrics_baseline is None:
            start_time = perf_counter()
            network_wait_before = reader_metrics.network_wait
            bytes_read_before = reader_metrics.bytes_read
        else:
            start_time, network_wait_before, bytes_read_before = metrics_baseline
        if revision >= constants.DBMS_MIN_REVISION_WITH_TEMPORARY_TABLES:
            await self.reader.read_str()
        if self.compression and not raw:
            block_reader.reader.timings = client_timings

        block = await block_reader.read()
        network_wait = reader_metrics.network_wait - network_wait_before
        decode = max(perf_counter() - start_time - network_wait, 0.0)
        client_timings.network_wait += network_wait
        client_timings.decode += decode
        client_timings.max_block_decode = max(client_timings.max_block_decode, decode)
        client_timings.blocks += 1
        client_timings.rows += block.num_rows
        if not self.compression:
            client_timings.bytes_raw += reader_metrics.bytes_read - bytes_read_before
        return block

    async def receive_exception(self):
        return await self.read_exception()

    async def read_exception(self, additional_message=None):
        code = await self.reader.read_int32()
        name = await self.reader.read_str()
        message = await self.reader.read_str()
        stack_trace = await self.reader.read_str()
        has_nested = bool(await self.reader.read_uint8())

        new_message = ""

        if additional_message:
            new_message += additional_message + ". "

        if name != "DB::Exception":
            new_message += name + ". "

        new_message += message
        if self.stack_track:
            new_message += ". Stack trace:\n\n" + stack_trace
        nested = None
        if has_nested:
            nested = await self.read_exception()

        return server_exception_for(code)(new_message, code, nested=nested)

    async def receive_profile_info(self):
        profile_info = BlockStreamProfileInfo(self.reader)
        await profile_info.read(self.server_info.used_revision)
        return profile_info

    async def receive_multistring_message(self, packet_type: int):
        num = ServerPacket.strings_in_message(packet_type)
        reader = self.reader
        if (
            packet_type == ServerPacket.TABLE_COLUMNS
            and self.compression
            and self.server_info.used_revision
            >= constants.DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS
        ):
            reader = CompressedBufferedReader(
                self.reader,
                self.reader.reader,
                self.buffer_size,
            )
        return [await reader.read_str() for _i in range(num)]

    async def receive_part_uuids(self):
        num = await self.reader.read_varint()
        return [UUID(int=await self.reader.read_uint128()) for _ in range(num)]

    def log_block(self, block: BaseBlock):
        column_names = [x[0] for x in block.columns_with_types]

        for row in block.get_rows():
            row = dict(zip(column_names, row))

            if 1 <= row["priority"] <= 8:
                priority = self.log_priorities[row["priority"]]
            else:
                priority = row[0]

            # thread_number in servers prior 20.x
            thread_id = row.get("thread_id") or row["thread_number"]

            logger.info(
                "[ %s ] [ %s ] {%s} <%s> %s: %s",
                row["host_name"],
                thread_id,
                row["query_id"],
                priority,
                row["source"],
                row["text"],
            )

    def _is_reusable_query_error(self, exc: Optional[BaseException]) -> bool:
        boundary_error = self._query_error_at_boundary
        return exc is not None and boundary_error is not None and boundary_error() is exc

    def _at_query_error_boundary(self, exc: Optional[ServerException]) -> bool:
        reader, writer = self.reader, self.writer
        if not (
            self.connected
            and self.is_query_executing
            and reader is not None
            and reader.position == reader.current_buffer_size
            and not reader.reader.at_eof()
            and reader.reader.exception() is None
            and writer is not None
            and writer.position == 0
            and writer.writer is not None
            and not writer.writer.is_closing()
        ):
            return False
        stream_buffer = getattr(reader.reader, "_buffer", None)
        if isinstance(stream_buffer, (bytes, bytearray)) and stream_buffer:
            return False
        if self.compression:
            if self.block_reader is None:
                return False
            block_reader = self.block_reader.reader
            if block_reader.position != block_reader.current_buffer_size:
                return False
        # The wire also carries server-side network and protocol failures.
        while isinstance(exc, ServerException):
            if exc.code in _PROTOCOL_AND_TRANSPORT_ERROR_CODES:
                return False
            exc = exc.nested
        return exc is None

    def _raise_query_exception(self, packet):
        # Only ordinary query response consumers opt in, after all client data
        # was sent and the entire Exception packet (including nested errors) was decoded.
        exc = packet.exception
        if isinstance(exc, ServerException) and self._at_query_error_boundary(exc):
            # Match the exact error without keeping its traceback on the idle connection.
            self._query_error_at_boundary = ref(exc)
            self._query_for_database_tracking = None
            self._metrics_query_sent_at = None
            self._cancel_target = None
            self.is_query_executing = False
        raise exc

    async def receive_packet(self, *, reuse_after_error=False):
        packet = await self._receive_packet()

        if packet.type == ServerPacket.EXCEPTION:
            if reuse_after_error:
                self._raise_query_exception(packet)
            raise packet.exception

        elif packet.type == ServerPacket.PROGRESS:
            self.last_query.store_progress(packet.progress)
            return True

        elif packet.type == ServerPacket.END_OF_STREAM:
            return False

        elif packet.type == ServerPacket.DATA:
            return packet

        elif packet.type == ServerPacket.TOTALS:
            return packet

        elif packet.type == ServerPacket.EXTREMES:
            return packet

        elif packet.type == ServerPacket.PROFILE_INFO:
            self.last_query.store_profile(packet.profile_info)
            return True

        else:
            return True

    async def _receive_packet(self, *, finalize_query=True, while_sending=None):
        try:
            receive = (
                self._receive_packet_impl()
                if finalize_query
                else self._receive_packet_impl(finalize_query=False)
            )
            if while_sending is None or while_sending.done():
                return await asyncio.wait_for(receive, timeout=self.send_receive_timeout)

            # RETURNING can send nothing until the client finishes uploading. Only
            # time this read after the writer has flushed all the outgoing data.
            packet = asyncio.create_task(receive)
            try:
                await asyncio.wait((packet, while_sending), return_when=asyncio.FIRST_COMPLETED)
                return await asyncio.wait_for(packet, timeout=self.send_receive_timeout)
            finally:
                if not packet.done():
                    packet.cancel()
                await asyncio.gather(packet, return_exceptions=True)
        except asyncio.CancelledError:
            if finalize_query:
                self.terminate()
            raise
        except asyncio.TimeoutError as e:
            if finalize_query:
                self.terminate()
            raise SocketTimeoutError(str(e)) from e
        except NetworkError:
            # The reader reports a clean close this way, a reset arrives as an OSError.
            if finalize_query:
                await self.disconnect()
            raise
        except (ConnectionError, OSError) as e:
            if finalize_query:
                await self.disconnect()
            raise NetworkError(str(e)) from e

    def _finish_query(self):
        # Deferred results can return to the caller before the server accepts USE.
        if self._query_for_database_tracking is not None:
            self.track_current_database(self._query_for_database_tracking)
            self._query_for_database_tracking = None
        self._cancel_target = None
        self.is_query_executing = False
        if self.reader is not None:
            self.reader._reset_buffer()

    async def _receive_packet_impl(self, *, finalize_query=True):
        packet = Packet()
        client_timings = self.last_query.client_timings if self.last_query is not None else None
        metrics_baseline = None
        if client_timings is not None:
            reader_metrics = self.reader.metrics
            metrics_baseline = (
                perf_counter(),
                reader_metrics.network_wait,
                reader_metrics.bytes_read,
            )

        packet.type = packet_type = await self.reader.read_varint()

        if packet_type == ServerPacket.DATA:
            if self._metrics_query_sent_at is not None:
                self.last_query.client_timings.ttfb = perf_counter() - self._metrics_query_sent_at
                self._metrics_query_sent_at = None
            packet.block = await self.receive_data(metrics_baseline=metrics_baseline)

        elif packet_type == ServerPacket.EXCEPTION:
            packet.exception = await self.receive_exception()

        elif packet.type == ServerPacket.PROGRESS:
            packet.progress = await self.receive_progress()
        elif packet.type == ServerPacket.PROFILE_INFO:
            packet.profile_info = await self.receive_profile_info()
        elif packet_type == ServerPacket.TOTALS:
            packet.block = await self.receive_data()

        elif packet_type == ServerPacket.EXTREMES:
            packet.block = await self.receive_data()

        elif packet_type == ServerPacket.LOG:
            block = await self.receive_data(
                raw=(
                    self.server_info.used_revision
                    < constants.DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS
                )
            )
            self.log_block(block)
        elif packet_type == ServerPacket.END_OF_STREAM:
            if finalize_query:
                self._finish_query()
        elif packet_type == ServerPacket.TABLE_COLUMNS:
            packet.multistring_message = await self.receive_multistring_message(packet_type)
        elif packet_type == ServerPacket.PART_UUIDS:
            packet.part_uuids = await self.receive_part_uuids()

        elif packet_type == ServerPacket.READ_TASK_REQUEST:
            packet.read_task_request = True

        elif packet_type in (
            ServerPacket.MERGE_TREE_ALL_RANGES_ANNOUNCEMENT,
            ServerPacket.MERGE_TREE_READ_TASK_REQUEST,
        ):
            if finalize_query:
                await self.disconnect()
            raise UnexpectedPacketFromServerError(
                f"Unsupported packet {ServerPacket.to_str(packet_type)} from server {self.get_server()}"
            )

        elif packet_type == ServerPacket.PROFILE_EVENTS:
            packet.block = await self.receive_data(
                raw=(
                    self.server_info.used_revision
                    < constants.DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS
                )
            )
            if self.last_query is not None:
                self.last_query.store_profile_events(packet.block)
        elif packet_type == ServerPacket.TIMEZONE_UPDATE:
            timezone = await self.reader.read_str()
            if timezone:
                logger.info("Server timezone changed to %s", timezone)
                self.server_info.session_timezone = timezone
        else:
            if finalize_query:
                await self.disconnect()
            raise UnknownPacketFromServerError(
                f"Unknown packet {packet_type} from server {self.get_server()}"
            )

        return packet

    async def packet_generator(self, progress=False) -> AsyncGenerator:
        try:
            while True:
                packet = (
                    await self._receive_progress_packet()
                    if progress
                    else await self.receive_packet(reuse_after_error=True)
                )
                if not packet:
                    break

                if packet is True:
                    continue

                if packet.type == ServerPacket.DATA:
                    # Awaits on already-buffered data never reach the event loop, so consecutive
                    # buffered blocks would otherwise decode back-to-back and starve co-resident
                    # tasks. Yielding here makes max_block_size an effective fairness knob.
                    await asyncio.sleep(0)
                yield packet
        except (Exception, asyncio.CancelledError, KeyboardInterrupt) as exc:
            self._finalize_failed_last_query(exc)
            if not self._is_reusable_query_error(exc):
                if isinstance(exc, (asyncio.CancelledError, SocketTimeoutError)):
                    self.terminate()
                else:
                    await self.disconnect()
            raise

    async def _receive_progress_packet(self):
        packet = await self._receive_packet()

        if packet.type == ServerPacket.EXCEPTION:
            self._raise_query_exception(packet)

        if packet.type == ServerPacket.PROGRESS:
            self.last_query.store_progress(packet.progress)
            return packet

        if packet.type == ServerPacket.END_OF_STREAM:
            return False

        if packet.type == ServerPacket.PROFILE_INFO:
            self.last_query.store_profile(packet.profile_info)
            return packet

        if packet.type == ServerPacket.PROFILE_EVENTS:
            return True

        if packet.type == ServerPacket.LOG:
            return True

        return packet

    async def receive_result(self, with_column_types=False, progress=False, columnar=False):
        generator = self.packet_generator(progress=progress)

        if progress:
            return ProgressQueryResult(
                self.reader, generator, with_column_types=with_column_types, columnar=columnar
            )

        else:
            result = QueryResult(
                self.reader, generator, with_column_types=with_column_types, columnar=columnar
            )
            return await result.get_result()

    async def receive_progress(self):
        progress = Progress(self.reader)
        await progress.read(
            self.server_info.used_revision,
        )
        return progress

    async def send_cancel(self):
        writer = self.writer
        await writer.write_varint(ClientPacket.CANCEL)
        await writer.flush()

    def _allow_query_cancel(self, query_owner: Optional[object] = None) -> None:
        # Only call after the final outgoing frame has been flushed. Use a fresh
        # target even when successive queries have the same owner.
        self._cancel_target = (self if query_owner is None else query_owner,)

    async def cancel(self, *, query_owner: Optional[object] = None) -> bool:
        """Send CANCEL for the current query without reading its response."""
        target = self._cancel_target
        if (
            target is None
            or (query_owner is not None and target[0] is not query_owner)
            or not self._on_running_loop()
        ):
            return False

        # Keep a later query from starting while the CANCEL write is in flight.
        async with self._lock:
            if (
                self._cancel_target is not target
                or not self.is_query_executing
                or not self.connected
                or self.writer is None
            ):
                return False
            self._cancel_target = None  # At most one CANCEL per query.
            writer = self.writer
            try:
                await self.send_cancel()
            except BaseException:
                # The packet may already be queued. Do not reuse this transport.
                if self.writer is writer:
                    self.terminate()
                raise
        return True

    async def send_addendum(self):
        revision = self.server_info.used_revision

        if revision >= constants.DBMS_MIN_PROTOCOL_VERSION_WITH_QUOTA_KEY:
            await self.writer.write_str(self.context.client_settings["quota_key"])

        if revision >= constants.DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS:
            await self.writer.write_str("notchunked")
            await self.writer.write_str("notchunked")

        if revision >= constants.DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL:
            await self.writer.write_varint(constants.DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION)

        await self.writer.flush()

    async def send_query(
        self,
        query: str,
        query_id: str = "",
        params: Optional[Mapping[str, Any]] = None,
    ):
        await self.writer.write_varint(ClientPacket.QUERY)
        await self.writer.write_str(query_id)
        revision = self.server_info.used_revision
        if revision >= constants.DBMS_MIN_REVISION_WITH_CLIENT_INFO:
            client_info = ClientInfo(self.client_name, self.writer, self.context)
            client_info.query_kind = QueryKind.INITIAL_QUERY
            client_info.client_revision = self.client_revision
            await client_info.write(revision)

        settings_as_strings = (
            revision >= constants.DBMS_MIN_REVISION_WITH_SETTINGS_SERIALIZED_AS_STRINGS
        )
        settings_flags = 0
        if self.settings_is_important:
            settings_flags |= SettingsFlags.IMPORTANT
        await write_settings(
            self.writer, self.context.settings, settings_as_strings, settings_flags
        )
        if (
            revision
            >= constants.DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES
        ):
            await self.writer.write_str("")
        if revision >= constants.DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET:
            await self.writer.write_str("")
        await self.writer.write_varint(QueryProcessingStage.COMPLETE)
        await self.writer.write_varint(self.compression)

        await self.writer.write_str(query)

        if revision >= constants.DBMS_MIN_PROTOCOL_VERSION_WITH_PARAMETERS:
            if self.context.client_settings["server_side_params"]:
                escaped = escape_params(params or {}, self.context, for_server=True)
            else:
                escaped = {}
            await write_settings(self.writer, escaped, True, SettingsFlags.CUSTOM)

        logger.debug("Query: %s", query)

        await self.writer.flush()
        if self.metrics_enabled:
            self._metrics_query_sent_at = perf_counter()

    async def _init_connection(self, host: str, port: int):
        attempt = self._connect_attempt
        self.host, self.port = host, port
        ssl_context = self._get_ssl_context()
        server_hostname = self.server_hostname or host if ssl_context else None
        reader, writer = await asyncio.open_connection(
            host,
            port,
            ssl=ssl_context,
            server_hostname=server_hostname,
        )
        buffered_writer = BufferedWriter(
            writer, self.buffer_size, timeout=self.send_receive_timeout
        )
        if self._connect_attempt is not attempt:
            self._abort_transport(buffered_writer)
            raise asyncio.CancelledError
        self.writer = buffered_writer
        self._loop = asyncio.get_running_loop()
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if self.tcp_keepalive:
                self._set_keepalive(sock)
        self.reader = BufferedReader(
            reader,
            self.buffer_size,
            metrics=ReaderMetrics() if self.metrics_enabled else None,
        )
        self.block_reader = self.get_block_reader()
        self.block_reader_raw = BlockReader(self.reader, self.writer, self.context)
        self.block_writer = self.get_block_writer()

        await self.send_hello()
        if self._connect_attempt is not attempt:
            raise asyncio.CancelledError
        await self.receive_hello()
        if self.server_info.used_revision >= constants.DBMS_MIN_PROTOCOL_VERSION_WITH_ADDENDUM:
            await self.send_addendum()
        if attempt is None:
            self.connected = True

    def reset_state(self):
        self.writer = None
        self.reader = None
        self.block_reader = None
        self.block_reader_raw = None
        self.block_writer = None
        self.connected = False
        self._loop = None

        self.client_trace_context = None
        self.server_info = None
        self.context.server_info = None

        self._cancel_target = None
        self.is_query_executing = False
        self._query_error_at_boundary = None
        self._query_for_database_tracking = None
        self._metrics_query_sent_at = None

    @staticmethod
    def _abort_transport(writer: Optional[BufferedWriter]) -> None:
        try:
            if writer is not None and writer.writer is not None:
                writer.writer.transport.abort()
        except (OSError, RuntimeError) as exc:
            logger.debug("Could not abort socket", exc_info=exc)

    def terminate(self):
        attempt = self._connect_attempt
        self._connect_attempt = None
        try:
            self._abort_transport(self.writer)
            if attempt is not None:
                attempt.cancel()
        finally:
            self.reset_state()

    async def disconnect(self, timeout: Optional[float] = None):
        if self._connect_attempt is not None:
            self.terminate()
            return
        if self.writer is None:
            if self.connected:
                self.reset_state()
            return

        try:
            if timeout is None:
                await self.writer.close()
            else:
                await asyncio.wait_for(self.writer.close(), timeout=timeout)
        except asyncio.TimeoutError:
            self.terminate()
            raise
        except (OSError, RuntimeError) as exc:
            # A writer's event loop may already be closed, or TLS teardown may fail.
            self.terminate()
            logger.debug("Socket closed", exc_info=exc)
        except BaseException:
            # Abort before reset_state drops the only handle to the transport.
            self.terminate()
            raise
        else:
            self.reset_state()

    async def _connect_with_timeout(self, host: str, port: int):
        if self.connect_timeout is not None and self.connect_timeout <= 0:
            self.terminate()
            raise asyncio.TimeoutError

        async def handshake():
            # An eager task factory can run the handshake before create_task returns.
            self._connect_attempt = asyncio.current_task()
            return await self._init_connection(host, port)

        attempt = self._connect_attempt = asyncio.create_task(handshake())
        try:
            # Unlike wait_for() on Python 3.9/3.10, wait() cannot swallow cancellation
            # of this caller if the handshake also finishes in the same loop turn.
            done, _ = await asyncio.wait((attempt,), timeout=self.connect_timeout)
            if self._connect_attempt is not attempt:
                raise asyncio.CancelledError
            if not done:
                raise asyncio.TimeoutError
            result = attempt.result()
        except BaseException:
            if self._connect_attempt is attempt:
                self.terminate()
            if not attempt.done():
                await asyncio.gather(attempt, return_exceptions=True)
            elif not attempt.cancelled():
                attempt.exception()
            raise
        self._connect_attempt = None
        self.connected = True
        return result

    async def ensure_connected(self):
        """Open a connection without racing query setup or replacing a ready session."""
        self._refresh_lock_for_running_loop()
        async with self._lock:
            if not self.connected:
                await self.connect()

    async def connect(self):
        if self.connected:
            await self.disconnect()
        logger.debug("Connecting. Database: %s. User: %s", self.database, self.user)
        err = None
        for host, port in self.hosts:
            logger.debug("Connecting to %s:%s", host, port)
            try:
                result = await self._connect_with_timeout(host, port)
            except (asyncio.TimeoutError, SocketTimeoutError, NetworkError, OSError) as e:
                err = e
                logger.warning("Failed to connect to %s:%s", host, port, exc_info=True)
            else:
                if err is not None:
                    logger.warning("Connected to the alternative address %s:%s", host, port)
                return result
        if err is not None:
            if isinstance(err, (SocketTimeoutError, NetworkError)):
                raise err
            if isinstance(err, asyncio.TimeoutError):
                raise SocketTimeoutError(str(err)) from err
            raise NetworkError(str(err)) from err

    async def execute(
        self,
        query,
        args=None,
        with_column_types=False,
        external_tables=None,
        query_id="",
        settings=None,
        types_check=False,
        columnar=False,
        *,
        _query_owner: Optional[object] = None,
    ):
        """
        Executes query.

        Establishes new connection if it wasn't established yet.
        After query execution connection remains intact for next queries.
        If connection can't be reused it will be closed and new connection will
        be created.

        :param query: query that will be send to server.
        :param args: substitution parameters for SELECT queries and data for
                       INSERT queries. Data for INSERT can be `list`, `tuple`
                       or :data:`~types.GeneratorType`.
                       Defaults to ``None`` (no parameters  or data).
        :param with_column_types: if specified column names and types will be
                                  returned alongside with result.
                                  Defaults to ``False``.
        :param external_tables: external tables to send.
                                Defaults to ``None`` (no external tables).
        :param query_id: the query identifier. If no query id specified
                         ClickHouse server will generate it.
        :param settings: dictionary of query settings.
                         Defaults to ``None`` (no additional settings).
        :param types_check: enables type checking of data for INSERT queries.
                            Causes additional overhead. Defaults to ``False``.
        :param columnar: if specified the result of the SELECT query will be
                         returned in column-oriented form.
                         It also allows to INSERT data in columnar form.
                         Defaults to ``False`` (row-like form).

        :return: * number of inserted rows for INSERT queries with data and no RETURNING.
                   INSERT with RETURNING yields a result set like SELECT.
                 * if `with_column_types=False`: `list` of `tuples` with
                   rows/columns.
                 * if `with_column_types=True`: `tuple` of 2 elements:
                    * The first element is `list` of `tuples` with
                      rows/columns.
                    * The second element information is about columns: names
                      and types.
        """

        start_time = time()
        # INSERT data is a list, tuple or generator; ordinary query parameters are a mapping.
        is_insert = isinstance(args, (list, tuple, GeneratorType))
        query, returning = _prepare_insert_returning(query, is_insert)
        async with ExecuteContext(self, query, settings):
            if is_insert:
                rv = await self.process_insert_query(
                    query,
                    args,
                    external_tables=external_tables,
                    query_id=query_id,
                    types_check=types_check,
                    columnar=columnar,
                    query_owner=_query_owner,
                    returning=returning,
                    with_column_types=with_column_types,
                )
            else:
                rv = await self.process_ordinary_query(
                    query,
                    args,
                    with_column_types=with_column_types,
                    external_tables=external_tables,
                    query_id=query_id,
                    types_check=types_check,
                    columnar=columnar,
                    query_owner=_query_owner,
                )
            self.last_query.store_elapsed(time() - start_time)
            client_timings = self.last_query.client_timings
            if client_timings is not None:
                metrics_logger.debug(
                    "query elapsed=%f network_wait=%f decode=%f decompress=%f "
                    "max_block_decode=%f ttfb=%f blocks=%d rows=%d "
                    "bytes_compressed=%d bytes_raw=%d",
                    self.last_query.elapsed,
                    client_timings.network_wait,
                    client_timings.decode,
                    client_timings.decompress,
                    client_timings.max_block_decode,
                    client_timings.ttfb,
                    client_timings.blocks,
                    client_timings.rows,
                    client_timings.bytes_compressed,
                    client_timings.bytes_raw,
                )
            return rv

    async def execute_with_progress(
        self,
        query,
        args=None,
        with_column_types=False,
        external_tables=None,
        query_id="",
        settings=None,
        types_check=False,
        columnar=False,
    ):
        """
        Executes SELECT query with progress information.
        See, :ref:`execute-with-progress`.

        :param query: query that will be send to server.
        :param args: substitution parameters for SELECT queries and data for
                       INSERT queries. Data for INSERT can be `list`, `tuple`
                       or :data:`~types.GeneratorType`.
                       Defaults to ``None`` (no parameters  or data).
        :param with_column_types: if specified column names and types will be
                                  returned alongside with result.
                                  Defaults to ``False``.
        :param external_tables: external tables to send.
                                Defaults to ``None`` (no external tables).
        :param query_id: the query identifier. If no query id specified
                         ClickHouse server will generate it.
        :param settings: dictionary of query settings.
                         Defaults to ``None`` (no additional settings).
        :param types_check: enables type checking of data for INSERT queries.
                            Causes additional overhead. Defaults to ``False``.
        :param columnar: if specified the result will be returned in
                         column-oriented form.
                         Defaults to ``False`` (row-like form).
        :return: :ref:`progress-query-result` proxy.
        """

        query, _ = _prepare_insert_returning(query, False)
        async with ExecuteContext(self, query, settings):
            return await self.process_ordinary_query_with_progress(
                query,
                params=args,
                with_column_types=with_column_types,
                external_tables=external_tables,
                query_id=query_id,
                types_check=types_check,
                columnar=columnar,
            )

    async def process_ordinary_query_with_progress(
        self,
        query: str,
        params: Optional[Mapping[str, Any]] = None,
        with_column_types: bool = False,
        external_tables: Optional[Iterable[Mapping]] = None,
        query_id: Optional[str] = None,
        types_check: bool = False,
        columnar: bool = False,
    ):
        if params is not None and not self.context.client_settings["server_side_params"]:
            query = self._substitute(query, params)

        await self.send_query(query, query_id=query_id, params=params)
        await self.send_external_tables(external_tables, types_check=types_check)
        self._allow_query_cancel()
        return await self.receive_result(
            with_column_types=with_column_types, progress=True, columnar=columnar
        )

    def make_query_settings(self, settings):
        settings = dict(settings or {})

        # Pick client-related settings.
        client_settings = self.client_settings.copy()
        for key in self.available_client_settings:
            if key in settings:
                client_settings[key] = settings.pop(key)

        self.context.client_settings = client_settings

        # The rest of settings are ClickHouse-related.
        query_settings = self.settings.copy()
        query_settings.update(settings)
        self.context.settings = query_settings

    def _on_running_loop(self) -> bool:
        """Whether this connection's streams live on the running event loop.

        asyncio streams are bound to the loop that created them; a pooled
        connection handed to another loop (pytest function-scoped loops,
        Celery async_to_sync building one loop per task) cannot do I/O on
        them and must be reconnected instead of trusted or pinged.
        """
        if self._loop is None or self._loop.is_closed():
            return False
        try:
            return asyncio.get_running_loop() is self._loop
        except RuntimeError:
            return False

    def _refresh_lock_for_running_loop(self) -> None:
        """Recreate the query lock when it is bound to a different loop.

        asyncio.Lock binds to a loop on first contention and then raises
        "bound to a different event loop" for any other loop. A connection
        crossing loops needs a fresh lock; the old loop is gone or foreign,
        so no live waiter can be orphaned. Uses the private binding slot
        defensively: if CPython internals change, this degrades to a no-op.
        """
        bound_loop = getattr(self._lock, "_loop", None)
        if bound_loop is None:
            return
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if bound_loop is not running_loop:
            logger.debug("Recreating connection lock for a new event loop")
            self._lock = asyncio.Lock()

    async def force_connect(self, settings=None):
        self._refresh_lock_for_running_loop()
        async with self._lock:
            if self.is_query_executing:
                raise PartiallyConsumedQueryError()

            writer = self.writer
            try:
                self.make_query_settings(settings)

                if not self.connected:
                    await self.connect()

                elif not self._on_running_loop():
                    if self.disable_reconnect:
                        raise NetworkError(
                            "Connection is bound to a different event loop, reconnect is disabled."
                        )
                    logger.info("Connection belongs to a closed event loop, reconnecting.")
                    await self.connect()

                elif not await self.ping():
                    if self.disable_reconnect:
                        raise NetworkError("Connection was closed, reconnect is disabled.")
                    logger.info("Connection was closed, reconnecting.")
                    await self.connect()
            except (asyncio.CancelledError, SocketTimeoutError):
                if writer is not None and self.writer is writer:
                    self.terminate()
                raise
            except (Exception, KeyboardInterrupt):
                if writer is not None and self.writer is writer:
                    await self.disconnect()
                raise

            # The server announces a session timezone for the statement it
            # applies to and never withdraws it, so the announcement cannot be
            # allowed to decide how the next statement's results are read.
            if self.server_info is not None:
                self.server_info.session_timezone = None

            self._query_error_at_boundary = None
            self._cancel_target = None
            self.is_query_executing = True

    async def process_ordinary_query(
        self,
        query: str,
        params: Optional[Mapping[str, Any]] = None,
        with_column_types: bool = False,
        external_tables: Optional[Iterable[Mapping]] = None,
        query_id: Optional[str] = None,
        types_check: bool = False,
        columnar: bool = False,
        *,
        query_owner: Optional[object] = None,
    ):
        if params is not None and not self.context.client_settings["server_side_params"]:
            query = self._substitute(query, params)

        await self.send_query(query, query_id=query_id, params=params)
        await self.send_external_tables(external_tables, types_check=types_check)
        self._allow_query_cancel(query_owner)
        return await self.receive_result(with_column_types=with_column_types, columnar=columnar)

    async def send_external_tables(self, tables, types_check=False):
        for table in tables or []:
            if not table["structure"]:
                raise ValueError(f'Empty table "{table["name"]}" structure')

            block = RowOrientedBlock(table["structure"], table["data"], types_check=types_check)
            await self.send_block(block, table_name=table["name"])

        # Empty block, end of data transfer.
        await self.send_block(RowOrientedBlock())

    async def send_block(self, block, table_name=""):
        await self.writer.write_varint(ClientPacket.DATA)

        revision = self.server_info.used_revision
        if revision >= constants.DBMS_MIN_REVISION_WITH_TEMPORARY_TABLES:
            await self.writer.write_str(
                table_name,
            )

        await self.block_writer.write(block)

    def _substitute(self, query: str, params: Mapping[str, Any]) -> str:
        """Substitute parameters, choosing the datetime spelling for this statement."""

        typed_datetime = self.typed_datetime_literals and not has_data_section(query)
        return self.substitute_params(query, params, self.context, typed_datetime=typed_datetime)

    @staticmethod
    def substitute_params(
        query: str,
        params: Mapping[str, Any],
        context=None,
        typed_datetime: bool = False,
    ) -> str:
        if not isinstance(params, Mapping):
            raise ValueError("Parameters are expected in dict form")

        style = os.environ.get(
            SUBSTITUTE_PARAMS_STYLE_ENV,
            SUBSTITUTE_PARAMS_STYLE_PYFORMAT,
        ).lower()
        style = _SUBSTITUTE_PARAMS_STYLE_ALIASES.get(style, style)

        escaped = escape_params(params, context, typed_datetime=typed_datetime)
        if style == SUBSTITUTE_PARAMS_STYLE_FORMAT:
            return query.format(**escaped)
        if style == SUBSTITUTE_PARAMS_STYLE_PYFORMAT:
            return query % escaped

        raise ValueError(f"{SUBSTITUTE_PARAMS_STYLE_ENV} must be one of: format, pyformat")

    @staticmethod
    def normalize_insert_query_for_data(query: str) -> str:
        match = _INSERT_VALUES_PLACEHOLDER_RE.match(query)
        return match.group("prefix").rstrip() if match is not None else query

    async def process_insert_query(
        self,
        query_without_data,
        data,
        external_tables=None,
        query_id=None,
        types_check=False,
        columnar=False,
        *,
        query_owner: Optional[object] = None,
        returning: bool = False,
        with_column_types: bool = False,
    ):
        duplex = (
            returning
            and self.server_info.used_revision >= constants.DBMS_MIN_REVISION_WITH_INSERT_RETURNING
        )
        if not returning:
            query_without_data = self.normalize_insert_query_for_data(query_without_data)
        await self.send_query(query_without_data, query_id=query_id)
        await self.send_external_tables(external_tables, types_check=types_check)

        if duplex:
            sample_block = await self.receive_sample_block(wait_for_timezone=True)
            return await self._process_insert_returning(
                sample_block, data, types_check, columnar, with_column_types, query_owner
            )

        sample_block = await self.receive_sample_block()
        if sample_block:
            rv = await self.send_data(
                sample_block, data, types_check=types_check, columnar=columnar
            )
            self._allow_query_cancel(query_owner)
            await self.receive_end_of_insert_query()
            return rv

    async def receive_end_of_insert_query(self):
        while True:
            packet = await self.receive_packet()

            if not packet:
                break

            if packet is True:
                continue

            message = self.unexpected_packet_message(
                "EndOfStream, Log, Progress or Exception", packet.type
            )
            raise UnexpectedPacketFromServerError(message)

    async def receive_sample_block(self, *, wait_for_timezone=False):
        sample = None
        while True:
            packet = (
                await self._receive_packet(finalize_query=False)
                if wait_for_timezone
                else await self._receive_packet()
            )

            if packet.type == ServerPacket.DATA and sample is None:
                if not wait_for_timezone:
                    return packet.block
                sample = packet.block
            elif packet.type == ServerPacket.TIMEZONE_UPDATE:
                if sample is not None:
                    return sample  # Even an empty update marks the end of the input header.
            elif packet.type == ServerPacket.EXCEPTION:
                raise packet.exception
            elif packet.type == ServerPacket.PROGRESS:
                self.last_query.store_progress(packet.progress)
            elif packet.type not in (
                ServerPacket.LOG,
                ServerPacket.TABLE_COLUMNS,
                ServerPacket.PROFILE_EVENTS,
            ):
                expected = "TimezoneUpdate" if sample is not None else "insert sample Data"
                raise UnexpectedPacketFromServerError(
                    self.unexpected_packet_message(expected, packet.type)
                )

    async def _process_insert_returning(
        self, sample, data, types_check, columnar, with_column_types, query_owner
    ):
        ending_upload = response_finished = False

        def mark_terminator():
            nonlocal ending_upload
            ending_upload = True

        async def upload():
            await self.send_data(
                sample,
                data,
                types_check=types_check,
                columnar=columnar,
                before_terminator=mark_terminator,
            )
            if not response_finished:
                self._allow_query_cancel(query_owner)

        async def data_packets():
            while True:
                packet = await self._receive_packet(finalize_query=False, while_sending=writer)
                if packet.type == ServerPacket.END_OF_STREAM:
                    if not ending_upload:
                        raise UnexpectedPacketFromServerError(
                            "Received EndOfStream before the INSERT RETURNING upload ended"
                        )
                    return
                if packet.type == ServerPacket.EXCEPTION:
                    raise packet.exception
                if packet.type == ServerPacket.PROGRESS:
                    self.last_query.store_progress(packet.progress)
                elif packet.type == ServerPacket.PROFILE_INFO:
                    self.last_query.store_profile(packet.profile_info)
                elif packet.type == ServerPacket.DATA:
                    yield packet

        async def receive():
            nonlocal response_finished
            try:
                return await QueryResult(
                    self.reader,
                    data_packets(),
                    with_column_types=with_column_types,
                    columnar=columnar,
                ).get_result()
            finally:
                response_finished = True
                self._cancel_target = None

        transport_writer = self.writer
        writer = asyncio.create_task(upload())
        reader = asyncio.create_task(receive())
        pending = {writer, reader}
        try:
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                if reader in done:
                    reader.result()
                if writer in done:
                    writer.result()
        except (Exception, asyncio.CancelledError, KeyboardInterrupt):
            response_finished = True
            self._cancel_target = None
            # Wake pending socket I/O even if wait_for races with cancellation on
            # older Python versions. Abort now, but keep busy until both tasks stop.
            self._abort_transport(transport_writer)
            for task in pending:
                task.cancel()
            # A repeated caller cancellation must not interrupt the join.
            cleanup = asyncio.gather(writer, reader, return_exceptions=True)
            cancelled = False
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    cancelled = True
            if self.writer is transport_writer:
                self.reset_state()
            if cancelled:
                raise asyncio.CancelledError()
            raise
        self._finish_query()
        return reader.result()

    async def send_data(
        self,
        sample_block,
        data,
        types_check=False,
        columnar=False,
        *,
        before_terminator: Optional[Callable[[], None]] = None,
    ):
        inserted_rows = 0

        client_settings = self.context.client_settings
        block_cls = ColumnOrientedBlock if columnar else RowOrientedBlock
        slicer = column_chunks if columnar else chunks

        for chunk in slicer(data, client_settings["insert_block_size"]):
            block = block_cls(
                columns_with_types=sample_block.columns_with_types,
                data=chunk,
                types_check=types_check,
            )
            await self.send_block(block)
            inserted_rows += block.num_rows

        # The peer may see the terminator before the local drain completes.
        if before_terminator is not None:
            before_terminator()
        await self.send_block(block_cls())
        return inserted_rows

    async def receive_profile_events(self):
        if self.server_info is None:
            return

        revision = self.server_info.used_revision
        if revision < constants.DBMS_MIN_PROTOCOL_VERSION_WITH_PROFILE_EVENTS_IN_INSERT:
            return

        while True:
            packet = await self._receive_packet()

            if packet.type == ServerPacket.PROFILE_EVENTS:
                break

            if packet.type == ServerPacket.PROGRESS:
                if self.last_query is not None:
                    self.last_query.store_progress(packet.progress)
                continue

            if packet.type == ServerPacket.TIMEZONE_UPDATE:
                continue

            if packet.type == ServerPacket.LOG:
                continue

            if packet.type == ServerPacket.EXCEPTION:
                raise packet.exception

            message = self.unexpected_packet_message(
                "ProfileEvents, Progress, Log or Exception", packet.type
            )
            raise UnexpectedPacketFromServerError(message)

    async def iter_process_ordinary_query(
        self,
        query: str,
        params: Optional[Mapping[str, Any]] = None,
        with_column_types: bool = False,
        external_tables: Optional[Iterable[Mapping]] = None,
        query_id: Optional[str] = None,
        types_check: bool = False,
        *,
        query_owner: Optional[object] = None,
    ):
        if params is not None and not self.context.client_settings["server_side_params"]:
            query = self._substitute(query, params)

        await self.send_query(query, query_id=query_id, params=params)
        await self.send_external_tables(external_tables, types_check=types_check)
        self._allow_query_cancel(query_owner)
        return self.iter_receive_result(with_column_types=with_column_types)

    def iter_receive_result(self, with_column_types=False):
        gen = self.packet_generator()

        return IterQueryResult(gen, with_column_types=with_column_types)

    def track_current_database(self, query):
        query = query.strip("; ")
        if query.lower().startswith("use "):
            self.database = query[4:].strip()

    async def execute_iter(
        self,
        query,
        args=None,
        with_column_types=False,
        external_tables=None,
        query_id="",
        settings=None,
        types_check=False,
        *,
        _query_owner: Optional[object] = None,
    ):
        """
        *New in version 0.0.14.*

        Executes SELECT query with results streaming. See, :ref:`execute-iter`.

        :param query: query that will be send to server.
        :param args: substitution parameters for SELECT queries and data for
                       INSERT queries. Data for INSERT can be `list`, `tuple`
                       or :data:`~types.GeneratorType`.
                       Defaults to ``None`` (no parameters  or data).
        :param with_column_types: if specified column names and types will be
                                  returned alongside with result.
                                  Defaults to ``False``.
        :param external_tables: external tables to send.
                                Defaults to ``None`` (no external tables).
        :param query_id: the query identifier. If no query id specified
                         ClickHouse server will generate it.
        :param settings: dictionary of query settings.
                         Defaults to ``None`` (no additional settings).
        :param types_check: enables type checking of data for INSERT queries.
                            Causes additional overhead. Defaults to ``False``.
        :return: :ref:`iter-query-result` proxy.
        """

        is_insert = isinstance(args, (list, tuple, GeneratorType))
        query, returning = _prepare_insert_returning(query, is_insert)
        async with ExecuteContext(self, query, settings):
            if is_insert:
                return await self.process_insert_query(
                    query,
                    args,
                    external_tables=external_tables,
                    query_id=query_id,
                    types_check=types_check,
                    columnar=False,
                    query_owner=_query_owner,
                    returning=returning,
                    with_column_types=with_column_types,
                )
            else:
                return await self.iter_process_ordinary_query(
                    query,
                    params=args,
                    with_column_types=with_column_types,
                    external_tables=external_tables,
                    query_id=query_id,
                    types_check=types_check,
                    query_owner=_query_owner,
                )
