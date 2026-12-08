"""Connection: one gRPC channel and its bidirectional stream, opened with the Nacos handshake."""

import asyncio
import logging
import socket
from collections.abc import AsyncGenerator, Awaitable, Mapping
from contextlib import asynccontextmanager
from types import MappingProxyType
from typing import Any, TypeVar

import anyio
import anyio.lowlevel
import anyio.to_thread
import grpc
import msgspec

from asyncnacos import __version__
from asyncnacos.exceptions import ProtocolError, UnansweredError, UnavailableError
from asyncnacos.protocol import Message, Request, Response, decode, encode
from asyncnacos.protocol.abilities import CLIENT_ABILITIES
from asyncnacos.protocol.messages.connection import (
    ClientDetectionRequest,
    ClientDetectionResponse,
    ConnectionSetupRequest,
    ConnectResetRequest,
    ConnectResetResponse,
    ErrorResponse,
    ServerCheckRequest,
    ServerCheckResponse,
    SetupAckRequest,
)
from asyncnacos.utils.background import background

from ..address import Address
from ..rpc import PushHandler
from ..tls import TLS

__all__ = ["Connection", "ConnectionSettings", "open_connection"]

_logger = logging.getLogger(__name__)

T = TypeVar("T")

_REQUEST_METHOD = "/Request/request"
_STREAM_METHOD = "/BiRequestStream/requestBiStream"
_CHANNEL_OPTIONS = (
    ("grpc.max_receive_message_length", 10 * 1024 * 1024),
    ("grpc.keepalive_time_ms", 6 * 60 * 1000),
    ("grpc.keepalive_timeout_ms", 20 * 1000),
    # The server tells clients apart by their TCP connection: a channel that reused the subchannel of a closed one
    # would get its connection id, and the cleanup of the old connection would remove the state of the new one.
    ("grpc.use_local_subchannel_pool", 1),
    # The library reads no environment variables, such as http_proxy or grpc_proxy.
    ("grpc.enable_http_proxy", 0),
)
_CLIENT_VERSION = f"Nacos-Python-Client:v{__version__}"
# A server that does not negotiate sends no acknowledgement; it has registered the connection after this delay.
_SETUP_DELAY = 0.1
_CLIENT_ERROR = -500
_CLOSE_TIMEOUT = 1.0


class Connection:
    """A handshaken connection to one server, a Session until its `open_connection` context exits.

    Attributes:
        address: The HTTP address of the server.
        last_active: When a request or a push last went through, on the AnyIO clock.
        reset: The ConnectResetRequest that ended the connection, or None.
    """

    def __init__(self, address: Address, check: ServerCheckResponse, channel: grpc.aio.Channel, client_ip: str) -> None:
        self.address = address
        self.last_active = anyio.current_time()
        self.reset: ConnectResetRequest | None = None
        self._id = check.connection_id or ""
        self._client_ip = client_ip
        self._abilities: Mapping[str, bool] = MappingProxyType({})
        self._unary = channel.unary_unary(_REQUEST_METHOD)
        self._call = channel.stream_stream(_STREAM_METHOD)()
        self._write_lock = anyio.Lock()
        self._acknowledged = anyio.Event()
        self._closed = anyio.Event()
        # Only this scope ends the reader, never a cancellation from outside: anyio 4.16 keeps the traceback of a
        # task that ends by a cancellation in a reference cycle, and the frames of grpc in it would keep the call
        # and its TCP connection alive until the garbage collector runs.
        self._reader = anyio.CancelScope(shield=True)

    @property
    def id(self) -> str:
        """The id the server gave the connection."""
        return self._id

    @property
    def abilities(self) -> Mapping[str, bool]:
        """The abilities of the server; empty when it does not negotiate them."""
        return self._abilities

    @property
    def closed(self) -> bool:
        """Whether the stream has ended, failed or been closed."""
        return self._closed.is_set()

    async def request(self, message: Request[Any], *, headers: Mapping[str, str], timeout: float) -> Response:
        """Send a request and wait for its response.

        Args:
            message: The request.
            headers: Headers of the Payload, such as the credentials of the request.
            timeout: Seconds to wait for the response.

        Returns:
            The response, whatever its result code or type.

        Raises:
            UnansweredError: The call failed, timed out or was cut by the closing channel; the server may have
                handled the request.
            ProtocolError: The server answered with something other than a response.
        """
        response = await _call(self._unary, self.address, message, headers, timeout, self._client_ip)
        self.last_active = anyio.current_time()
        return response

    async def wait_closed(self) -> None:
        """Return once the stream has ended, failed or been closed."""
        await self._closed.wait()

    def abandon(self) -> None:
        """Stop reading the stream at once, so that the connection closes without waiting for the server."""
        self._reader.cancel()

    async def close(self) -> None:
        """End the stream after answering the push in progress, within a short bound, then stop reading it."""
        with anyio.move_on_after(_CLOSE_TIMEOUT):
            async with self._write_lock:
                await _end(self._call)
        self._reader.cancel()

    def __repr__(self) -> str:
        return f"Connection({self.address}, {self._id!r})"

    async def _setup(self, labels: Mapping[str, str], tenant: str, *, negotiate: bool, timeout: float) -> None:
        setup = ConnectionSetupRequest(
            client_version=_CLIENT_VERSION, tenant=tenant, labels=dict(labels), ability_table=dict(CLIENT_ABILITIES)
        )
        await self._write(setup)
        if negotiate:
            with anyio.move_on_after(timeout) as wait:
                await self._acknowledged.wait()
            if wait.cancelled_caught:
                raise UnavailableError(f"{self.address} did not acknowledge the connection setup")
        else:
            await anyio.sleep(_SETUP_DELAY)
        if self._closed.is_set():
            raise UnavailableError(f"{self.address} closed the stream during the connection setup")

    def _release(self) -> None:
        # The services may keep a closed connection referenced from the frames of their cancelled tasks.
        del self._call

    async def _read(self, handle: PushHandler) -> None:
        try:
            with self._reader:
                while (message := await self._receive()) is not None:
                    await self._dispatch(message, handle)
        finally:
            self._closed.set()
            self._acknowledged.set()

    async def _receive(self) -> Message | None:
        while True:
            try:
                data = await _grpc(self._call.read())
            except grpc.aio.AioRpcError as exc:
                self._log_lost("Lost %r: the stream failed with %s", self, exc.code().name)
                return None
            if data is grpc.aio.EOF:
                self._log_lost("Lost %r: the server ended the stream", self)
                return None
            try:
                message, _ = decode(data)
            except ProtocolError as exc:
                _logger.warning("Ignored a push that %s sent: %s", self.address, exc.message)
                continue
            return message

    def _log_lost(self, message: str, *args: object) -> None:
        # Once the client has stopped the reader, the end of the stream is expected.
        _logger.log(logging.DEBUG if self._reader.cancel_called else logging.WARNING, message, *args)

    async def _dispatch(self, message: Message, handle: PushHandler) -> None:
        if isinstance(message, SetupAckRequest):
            self._abilities = MappingProxyType(dict(message.ability_table or {}))
            self._acknowledged.set()
            return
        if not isinstance(message, Request):
            _logger.debug("Ignored a %s that %s sent on the stream", type(message).__name__, self.address)
            return

        self.last_active = anyio.current_time()
        async with self._write_lock:
            response = await _answer(message, handle)
            if response is not None:
                await self._write(msgspec.structs.replace(response, request_id=message.request_id))
        if isinstance(message, ConnectResetRequest):
            _logger.info("%s asked %r to reconnect", self.address, self)
            self.reset = message
            self._reader.cancel()

    async def _write(self, message: Message) -> None:
        try:
            await _grpc(self._call.write(encode(message, client_ip=self._client_ip)))
        except (grpc.aio.AioRpcError, asyncio.InvalidStateError) as exc:
            _logger.debug("Could not send a %s to %s: %r", type(message).__name__, self.address, exc)


class ConnectionSettings(msgspec.Struct, frozen=True, kw_only=True):
    """How to connect to a server and what to tell it in the connection setup.

    Attributes:
        port_offset: Added to the port of a server address to get its gRPC port.
        labels: The labels of the connection setup.
        tenant: The namespace of the connection setup.
        tls: TLS settings, or None for a plaintext channel.
        timeout: Seconds to wait for the server check, and for the acknowledgement of the setup.
    """

    port_offset: int
    labels: Mapping[str, str]
    tenant: str
    tls: TLS | None
    timeout: float


@asynccontextmanager
async def open_connection(
    address: Address, settings: ConnectionSettings, handle: PushHandler
) -> AsyncGenerator[Connection]:
    """Connect to a server, hold the connection while the context is open, then close it.

    The handshake checks the server, opens the stream, sends the connection setup and waits until the server has
    registered the connection. A reader task answers the pushes one at a time, in the order they arrive: client
    detection and connect reset itself, every other one with `handle`. A connect reset ends the connection. Every
    payload carries, as its `clientIp`, the local address of the route to the server, which the server uses to
    match gray configurations and to list the connections.
    Leaving the context normally ends the stream after answering the push in progress; an exception or a cancellation
    releases the stream and the channel at once.

    Args:
        address: The HTTP address of the server.
        settings: How to connect and what to send in the connection setup.
        handle: Answers the pushes of the services.

    Yields:
        The ready connection.

    Raises:
        UnavailableError: The server could not be reached or did not complete the handshake.
        ProtocolError: The server answered the server check with something other than a response.
    """
    target = Address(address.host, address.port + settings.port_offset)
    channel = _channel(target, settings.tls)
    connection: Connection | None = None
    try:
        # A resolver that hangs must not outlast the timeout, nor a cancellation such as the client closing.
        with anyio.move_on_after(settings.timeout) as resolving:
            client_ip = await anyio.to_thread.run_sync(_local_ip, target, abandon_on_cancel=True)
        if resolving.cancelled_caught:
            raise UnavailableError(f"{target.host} did not resolve within {settings.timeout} s")
        response = await _call(
            channel.unary_unary(_REQUEST_METHOD), address, ServerCheckRequest(), {}, settings.timeout, client_ip
        )
        if not isinstance(response, ServerCheckResponse) or not response.success:
            raise UnavailableError(f"{address} refused the server check: {response.message}", code=response.error_code)
        connection = Connection(address, response, channel, client_ip)
        async with background(connection._read, handle):
            try:
                await connection._setup(
                    settings.labels,
                    settings.tenant,
                    negotiate=response.support_ability_negotiation,
                    timeout=settings.timeout,
                )
                _logger.debug("Opened %r", connection)
                yield connection
                await connection.close()
            finally:
                connection.abandon()
                with anyio.CancelScope(shield=True), anyio.move_on_after(_CLOSE_TIMEOUT):
                    await connection.wait_closed()
    finally:
        with anyio.CancelScope(shield=True), anyio.move_on_after(_CLOSE_TIMEOUT):
            await channel.close()
        if connection is not None:
            connection._release()


def _local_ip(target: Address) -> str:
    # Connecting a UDP socket sends nothing: it only chooses the local address of the route to the server.
    try:
        family, _, _, _, sockaddr = socket.getaddrinfo(target.host, target.port, type=socket.SOCK_DGRAM)[0]
        with socket.socket(family, socket.SOCK_DGRAM) as sock:
            sock.connect(sockaddr)
            return sock.getsockname()[0]
    except OSError as exc:
        _logger.debug("Could not find the local address that reaches %s: %r", target, exc)
        return ""


def _channel(target: Address, tls: TLS | None) -> grpc.aio.Channel:
    if tls is None:
        return grpc.aio.insecure_channel(str(target), options=_CHANNEL_OPTIONS)
    credentials = grpc.ssl_channel_credentials(
        root_certificates=tls.ca, private_key=tls.key, certificate_chain=tls.cert
    )
    override = () if tls.server_name is None else (("grpc.ssl_target_name_override", tls.server_name),)
    return grpc.aio.secure_channel(str(target), credentials, options=_CHANNEL_OPTIONS + override)


async def _call(
    method: grpc.aio.UnaryUnaryMultiCallable,
    address: Address,
    message: Request[Any],
    headers: Mapping[str, str],
    timeout: float,
    client_ip: str,
) -> Response:
    task = asyncio.current_task()
    cancellations = 0 if task is None else task.cancelling()
    try:
        data = await _grpc(method(encode(message, headers, client_ip), timeout=timeout))
    except grpc.aio.AioRpcError as exc:
        raise UnansweredError(f"{type(message).__name__} to {address} failed: {exc.code().name}") from exc
    except asyncio.CancelledError:
        # grpc.aio also cancels the calls of a channel that closes; only a cancellation that this task received
        # during the call propagates. One it received before still counts while its shielded cleanup sends this.
        if task is not None and task.cancelling() > cancellations:
            raise
        raise UnansweredError(f"{type(message).__name__} to {address} failed: the connection closed") from None
    response, _ = decode(data)
    if not isinstance(response, Response):
        raise ProtocolError(f"{address} answered {type(message).__name__} with a {type(response).__name__}")
    return response


async def _grpc(operation: Awaitable[T]) -> T:
    try:
        return await operation
    except asyncio.CancelledError:
        # grpc.aio may replace the cancellation of the task with a bare CancelledError, which no AnyIO cancel scope
        # recognizes as its own; this checkpoint raises the cancellation of the scope instead, if a scope called for
        # one, so that the scope catches it.
        await anyio.lowlevel.checkpoint_if_cancelled()
        raise


async def _answer(request: Request[Any], handle: PushHandler) -> Response | None:
    if isinstance(request, ClientDetectionRequest):
        return ClientDetectionResponse()
    if isinstance(request, ConnectResetRequest):
        return ConnectResetResponse()

    try:
        return await handle(request)
    except Exception:
        _logger.exception("Could not handle a pushed %s; answering with an error", type(request).__name__)
        return ErrorResponse(result_code=500, error_code=_CLIENT_ERROR, message="Handle server request error")


async def _end(call: grpc.aio.StreamStreamCall) -> None:
    try:
        await _grpc(call.done_writing())
    except (grpc.aio.AioRpcError, asyncio.InvalidStateError) as exc:
        _logger.debug("Could not end the stream: %r", exc)
