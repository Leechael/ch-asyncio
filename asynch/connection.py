from types import MappingProxyType
from typing import Optional

from asynch.cursors import Cursor
from asynch.errors import NetworkError, NotSupportedError, SocketTimeoutError
from asynch.proto import constants
from asynch.proto.connection import Connection as ProtoConnection
from asynch.proto.models.enums import ConnectionStatus
from asynch.proto.utils.dsn import parse_dsn


class Connection:
    def __init__(
        self,
        dsn: Optional[str] = None,
        user: str = constants.DEFAULT_USER,
        password: str = constants.DEFAULT_PASSWORD,
        host: str = constants.DEFAULT_HOST,
        port: Optional[int] = None,
        database: str = constants.DEFAULT_DATABASE,
        cursor_cls=Cursor,
        echo: bool = False,
        stack_track: bool = False,
        **kwargs,
    ):
        if dsn:
            config = parse_dsn(dsn)
            # Explicit arguments win over the DSN, but `settings` is a mapping:
            # merge it key by key so an explicit `settings` argument does not
            # silently discard the settings the DSN query string carries.
            settings = {**config.get("settings", {}), **kwargs.get("settings", {})}
            config.update(kwargs)
            if settings:
                config["settings"] = settings
            default_port = (
                constants.DEFAULT_SECURE_PORT if config.get("secure") else constants.DEFAULT_PORT
            )
            port = config.get("port", None) or (default_port if port is None else port)
            if "port" not in config:
                config["port"] = port
            self._connection = ProtoConnection(**config, stack_track=stack_track)
            user = config.get("user", None) or user
            password = config.get("password", None) or password
            host = config.get("host", None) or host
            database = config.get("database", None) or database
        else:
            if port is None:
                port = (
                    constants.DEFAULT_SECURE_PORT
                    if kwargs.get("secure")
                    else constants.DEFAULT_PORT
                )
            self._connection = ProtoConnection(
                host=host,
                port=port,
                database=database,
                user=user,
                password=password,
                stack_track=stack_track,
                **kwargs,
            )
        self._dsn = dsn
        # dsn parts
        self._user = user
        self._password = password
        self._host = host
        self._port = port
        self._database = database
        # connection additional settings
        self._opened: bool = False
        self._closed: bool = False
        self._cursor_cls = cursor_cls
        self._connection_kwargs = kwargs
        self._echo = echo

    async def __aenter__(self) -> "Connection":
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    def __repr__(self) -> str:
        cls_name = type(self).__name__
        status = self.status
        return f"<{cls_name} object at 0x{id(self):x}; status: {status}>"

    @property
    def opened(self) -> Optional[bool]:
        """Return True if the connection is opened.

        :returns: the connection open status
        :rtype: bool
        """

        return self._opened

    @property
    def closed(self) -> bool:
        """Return True if the connection is closed.

        :returns: the connection close status
        :rtype: bool
        """

        return self._closed

    @property
    def connected(self) -> Optional[bool]:
        return self._connection.connected

    @property
    def last_query(self):
        return self._connection.last_query

    @property
    def settings(self):
        return MappingProxyType(self._connection.settings)

    @property
    def is_query_executing(self) -> bool:
        return self._connection.is_query_executing

    @property
    def status(self) -> str:
        """Return the status of the connection.

        Closed means the user closed the connection or the wire disconnected.

        :raise ConnectionError: an unresolved connection state
        :return: the Connection object status
        :rtype: str (ConnectionStatus StrEnum)
        """

        if not (self._opened or self._closed):
            return ConnectionStatus.created.value
        if self._opened and not self._closed:
            return (
                ConnectionStatus.opened.value if self.connected else ConnectionStatus.closed.value
            )
        if self._closed and not self._opened:
            return ConnectionStatus.closed.value
        raise ConnectionError(f"{self} is in an unknown state")

    @property
    def host(self) -> str:
        """The connected host, or the first configured one while not connected."""
        return self._connection.host if self.connected else self._host

    @property
    def port(self) -> int:
        """The connected port, or the first configured one while not connected."""
        return self._connection.port if self.connected else self._port

    @property
    def user(self) -> str:
        return self._user

    @property
    def password(self) -> str:
        return self._password

    @property
    def database(self) -> str:
        return self._database

    @property
    def echo(self) -> bool:
        return self._echo

    async def close(self, timeout: Optional[float] = None) -> None:
        """Close gracefully, aborting the transport on timeout or cancellation.

        By default, wait indefinitely for graceful close. A timeout is in
        seconds and raises `asyncio.TimeoutError` after the connection is closed.
        """

        try:
            if timeout is None:
                await self._connection.disconnect()
            else:
                await self._connection.disconnect(timeout=timeout)
        finally:
            self._opened = False
            self._closed = True

    def terminate(self) -> None:
        """Abort the transport and mark the connection closed without waiting."""

        try:
            self._connection.terminate()
        finally:
            self._opened = False
            self._closed = True

    async def commit(self):
        return None

    async def connect(self) -> None:
        if self.connected:
            return
        await self._connection.ensure_connected()
        self._opened = True
        if self._closed:
            self._closed = False

    def cursor(self, cursor: Optional[type[Cursor]] = None, *, echo: bool = False) -> Cursor:
        """Return the cursor object for the connection.

        When a parameter is interpreted as True,
        it takes precedence over the corresponding default value.
        If the `cursor` is None, but the `echo` is True,
        then a default Cursor instance will be created
        with echoing even if the `self.echo` returns False.

        :param cursor Optional[type[Cursor]]: Cursor factory class
        :param echo bool: to override the `Connection.echo` parameter for a cursor

        :return: a cursor object of the given connection
        :rtype: Cursor
        """

        cursor_cls = cursor or self._cursor_cls
        return cursor_cls(self, echo or self.echo)

    async def ping(self) -> None:
        """Send a native Ping on an already open, idle connection.

        Never open or reconnect the connection. Raise ``NetworkError`` for an
        unavailable connection, ``SocketTimeoutError`` on timeout,
        ``PartiallyConsumedQueryError`` for an active query, or ``InterfaceError``
        for a connection owned by another live event loop.
        """
        await self._connection.check_ping()

    async def cancel(self) -> bool:
        """Send CANCEL for the current query from another task on the same loop.

        Return True if a packet was sent, not whether the server stopped the
        query. Return False if there is no cancellable query, including while
        query data is still being sent. The query caller must consume its
        response (including any streamed results) before reusing the connection.
        """
        return await self._connection.cancel()

    async def _refresh(self) -> None:
        """Refresh the connection.

        Attempting to ping and if failed,
        then trying to connect again.
        If the reconnection does not work,
        an Exception is propagated.

        :raises ConnectionError:
            1. refreshing created, i.e., not opened connection
            2. refreshing already closed connection

        :return: None
        """

        if not self._opened:
            msg = f"the {self} is not opened to be refreshed"
            raise ConnectionError(msg)
        if self._closed:
            msg = f"the {self} is already closed"
            raise ConnectionError(msg)

        try:
            await self.ping()
        except (NetworkError, SocketTimeoutError):
            # Ping already fenced a failed transport. Do not close a replacement.
            await self.connect()

    async def rollback(self):
        raise NotSupportedError
