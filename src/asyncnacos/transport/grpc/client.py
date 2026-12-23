"""connect_grpc: the gRPC connection of one service module, kept ready across server failures."""

import itertools
import logging
import random
from collections.abc import AsyncGenerator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import TypeVar, cast

import anyio

from asyncnacos.exceptions import NacosError, UnansweredError, UnavailableError
from asyncnacos.protocol import Module, Request, Resource, Response
from asyncnacos.protocol.messages.connection import ConnectResetRequest, HealthCheckRequest
from asyncnacos.utils.background import background
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.failure import report_failure, report_recovery
from asyncnacos.utils.latest import Latest

from ..address import Address
from ..rpc import PushHandler, Rpc, Session, Signer, check_response
from ..tls import TLS
from .connection import Connection, ConnectionSettings, open_connection

__all__ = ["connect_grpc"]

_logger = logging.getLogger(__name__)

R = TypeVar("R", bound=Response)

_DEFAULT_BACKOFF = Backoff()
_RETRIES = 3
_RETRY_DELAY = 0.1
_HEALTH_CHECK_TRIES = 3
_HEALTH_CHECK_TIMEOUT = 3.0
_UNREGISTERED = 301
_NO_RIGHT = 403
# A connection that ends sooner counts as a failed attempt, so that a server dropping every connection gets backoff.
_STABLE = 3.0


@asynccontextmanager
async def connect_grpc(
    *,
    module: Module,
    servers: Latest[Sequence[Address]],
    handle: PushHandler,
    signer: Signer | None = None,
    namespace: str = "",
    tls: TLS | None = None,
    timeout: float = 3.0,
    backoff: Backoff = _DEFAULT_BACKOFF,
    keepalive: float = 5.0,
    port_offset: int = 1000,
    labels: Mapping[str, str] | None = None,
) -> AsyncGenerator[Rpc]:
    """Keep a connection to one of the servers while the context is open.

    A supervisor task tries the servers in turn, from a random start. When every server of a round has failed, it
    waits with the backoff. It reconnects when the connection is lost, fails its health check, is reset by the
    server or is unknown to the server, and when its server leaves the list. The health check runs when nothing went
    through the connection for `keepalive` seconds. A connection that ends within a few seconds counts as a failed
    attempt.

    The connection answers client detection and connect reset itself; other pushes go to `handle`. The channels
    connect directly, ignoring proxy environment variables such as `grpc_proxy`.

    Leaving the context normally ends the stream after answering the push in progress; an exception or a
    cancellation releases everything at once. Either way the iterations of `Rpc.sessions` end.

    Args:
        module: The service module, sent as the `module` label.
        servers: The server list and its changes; it may be empty for a while.
        handle: Answers the pushes of the services; it must not await I/O.
        signer: Adds credentials to each request, or None to send none.
        namespace: The namespace of the connection setup.
        tls: TLS settings, or None for plaintext channels.
        timeout: Seconds that entering waits for the first connection, and the default time limit of a request,
            retries included.
        backoff: The delays between rounds of failed connection attempts, and between tries of a request while the
            server is busy.
        keepalive: Seconds without traffic after which the connection is health checked.
        port_offset: Added to the port of a server address to get its gRPC port.
        labels: Extra labels of the connection setup; `source`, `module` and `tls.enable` are always set.

    Yields:
        The Rpc of the connection.

    Raises:
        UnavailableError: No connection was ready within the timeout.
    """
    settings = ConnectionSettings(
        port_offset=port_offset,
        labels={**(labels or {}), "source": "sdk", "module": module, "tls.enable": "false" if tls is None else "true"},
        tenant=namespace,
        tls=tls,
        timeout=timeout,
    )
    current: Latest[Connection | None] = Latest(None)
    try:
        async with background(_supervise, settings, handle, servers, current, backoff, keepalive):
            if await _ready(current, timeout) is None:
                raise UnavailableError(f"No {module} server was ready within {timeout} s")
            yield _GrpcRpc(current, signer, timeout, backoff)
            live = current.value
            if live is not None:
                await live.close()
    finally:
        current.close()


class _GrpcRpc:
    """The Rpc of `connect_grpc`, which follows the connection that the supervisor publishes."""

    def __init__(
        self, current: Latest[Connection | None], signer: Signer | None, timeout: float, backoff: Backoff
    ) -> None:
        self._current = current
        self._signer = signer
        self._timeout = timeout
        self._backoff = backoff

    async def request(
        self,
        message: Request[R],
        *,
        resource: Resource,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        session: Session | None = None,
        idempotent: bool = True,
    ) -> R:
        """Send a request; see `Rpc.request`."""
        limit = self._timeout if timeout is None else timeout
        headers = {**(headers or {}), **({} if self._signer is None else self._signer.headers(resource))}
        if session is not None:
            # The sessions of this Rpc are its connections.
            return await self._request_on(cast(Connection, session), message, headers, limit)
        failure = "no connection was ready"
        unknown: Connection | None = None
        # Whether an attempt was sent that no server answered: such a request may have been handled all the same.
        sent = False
        # The answers of a busy server are no failed attempts: it is asked again after each delay of the backoff.
        busy = self._backoff.delays()
        attempt = 0
        pause = 0.0
        with anyio.move_on_after(limit):
            while attempt <= _RETRIES:
                if pause:
                    await anyio.sleep(pause)
                pause = min(_RETRY_DELAY, limit / 3)
                try:
                    connection = await _connection(self._current, unknown)
                except UnavailableError as exc:
                    failure = exc.message
                    break
                failure = f"{connection.address} did not answer"
                before, sent = sent, True
                try:
                    response = await connection.request(message, headers=headers, timeout=limit)
                except UnansweredError as exc:
                    failure = exc.message
                    if not idempotent:
                        break
                    _logger.debug("%s failed on attempt %d: %s", type(message).__name__, attempt + 1, failure)
                    attempt += 1
                    continue
                if not self._known(connection, response):
                    # A server that no longer knows the connection has not handled this attempt.
                    sent = before
                    failure = f"{connection.address} no longer knows the connection"
                    unknown = connection
                    attempt += 1
                    continue
                try:
                    return check_response(message, response)
                except UnavailableError as exc:
                    # Only a busy server answers so, which has not handled this attempt.
                    sent = before
                    failure = f"{connection.address} is busy: {exc.message}"
                    pause = next(busy)
                    _logger.debug("%s found %s busy: %s", type(message).__name__, connection.address, exc.message)
        if sent:
            raise UnansweredError(
                f"{type(message).__name__} got no answer within {limit} s: {failure}; the server may have handled it"
            )
        raise UnavailableError(f"{type(message).__name__} was not handled within {limit} s: {failure}")

    async def sessions(self) -> AsyncGenerator[Session]:
        """Iterate over the current session and each new one; see `Rpc.sessions`."""
        async for connection in self._current:
            if connection is not None and not connection.closed:
                yield connection

    async def abilities(self) -> Mapping[str, bool]:
        """Return the abilities of the server of a session; see `Rpc.abilities`."""
        connection = await _ready(self._current, self._timeout)
        if connection is None:
            raise UnavailableError(f"No server was ready within {self._timeout} s")

        return connection.abilities

    async def _request_on(
        self, connection: Connection, message: Request[R], headers: Mapping[str, str], limit: float
    ) -> R:
        if connection.closed:
            raise UnavailableError(f"{type(message).__name__} was not sent: its connection {connection.id} closed")
        response = await connection.request(message, headers=headers, timeout=limit)
        if not self._known(connection, response):
            raise UnavailableError(f"{type(message).__name__} was not handled: {connection.address} no longer knows it")
        return check_response(message, response)

    def _known(self, connection: Connection, response: Response) -> bool:
        """Return whether the server knew the connection that `response` came on, abandoning one that it did not."""
        if response.error_code == _NO_RIGHT and self._signer is not None:
            self._signer.refresh()
        if response.error_code != _UNREGISTERED:
            return True
        _logger.warning("%s no longer knows %r; reconnecting", connection.address, connection)
        connection.abandon()
        return False


async def _ready(current: Latest[Connection | None], timeout: float) -> Connection | None:
    with anyio.move_on_after(timeout):
        return await _connection(current, None)
    return None


async def _connection(current: Latest[Connection | None], excluding: Connection | None) -> Connection:
    async for connection in current:
        if connection is not None and connection is not excluding and not connection.closed:
            return connection
    raise UnavailableError("The connection is closed")


async def _supervise(
    settings: ConnectionSettings,
    handle: PushHandler,
    servers: Latest[Sequence[Address]],
    current: Latest[Connection | None],
    backoff: Backoff,
    keepalive: float,
) -> None:
    rotation = itertools.count(random.randrange(1 << 16))
    delays = backoff.delays()
    failures = 0
    reset: ConnectResetRequest | None = None
    while True:
        addresses = servers.value
        if not addresses:
            delay = next(delays)
            report_failure(UnavailableError("The server list is empty"), "choose a server", delay)
            await anyio.sleep(delay)
            continue
        address = _choose(addresses, reset, rotation)
        reset = None
        connected = anyio.current_time()
        try:
            reset = await _serve(address, settings, handle, servers, current, keepalive)
        except Exception as exc:
            report_failure(exc, f"connect to {address}")
        else:
            if anyio.current_time() - connected >= _STABLE:
                failures = 0
                delays = backoff.delays()
                continue
        failures += 1
        if failures >= len(addresses):
            failures = 0
            delay = next(delays)
            # Each failed attempt was reported already.
            _logger.debug("No server answered; retrying in %.1f s", delay)
            await anyio.sleep(delay)


def _choose(addresses: Sequence[Address], reset: ConnectResetRequest | None, rotation: Iterator[int]) -> Address:
    if reset is not None and reset.server_ip:
        named = [address for address in addresses if address.host == reset.server_ip]
        exact = [address for address in named if str(address.port) == reset.server_port]
        if named:
            return (exact or named)[0]
        _logger.warning("Asked to reconnect to %s, which is not in the server list; choosing another", reset.server_ip)
    return addresses[next(rotation) % len(addresses)]


async def _serve(
    address: Address,
    settings: ConnectionSettings,
    handle: PushHandler,
    servers: Latest[Sequence[Address]],
    current: Latest[Connection | None],
    keepalive: float,
) -> ConnectResetRequest | None:
    async with open_connection(address, settings, handle) as connection:
        _logger.info("Connected to %s with connection %s", address, connection.id)
        report_recovery()
        current.publish(connection)
        try:
            async with background(_check_health, connection, keepalive), background(_follow, connection, servers):
                await connection.wait_closed()
        finally:
            current.publish(None)
        _logger.info("Disconnected from %s; reconnecting", address)
    return connection.reset


async def _check_health(connection: Connection, keepalive: float) -> None:
    while True:
        # The deadline may have passed already: the setup can outlast keepalive, and time passes after the check below.
        await anyio.sleep(max(0.0, connection.last_active + keepalive - anyio.current_time()))
        if anyio.current_time() - connection.last_active < keepalive:
            continue
        if not await _healthy(connection):
            _logger.warning("%s failed the health check; reconnecting", connection.address)
            connection.abandon()
            return


async def _healthy(connection: Connection) -> bool:
    for _ in range(_HEALTH_CHECK_TRIES):
        try:
            response = await connection.request(HealthCheckRequest(), headers={}, timeout=_HEALTH_CHECK_TIMEOUT)
        except NacosError:
            continue
        return response.success
    return False


async def _follow(connection: Connection, servers: Latest[Sequence[Address]]) -> None:
    async for addresses in servers:
        if connection.address not in addresses:
            _logger.info("%s left the server list; switching servers", connection.address)
            await connection.close()
            return
