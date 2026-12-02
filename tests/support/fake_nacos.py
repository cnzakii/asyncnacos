"""FakeNacos: an in-process Nacos gRPC server on loopback that tests script."""

import asyncio
import inspect
import itertools
from collections.abc import Awaitable, Callable, Mapping
from contextlib import aclosing
from types import MappingProxyType
from typing import Any, Literal, Self, TypeVar

import anyio
import grpc
import msgspec

from asyncnacos.core.args import ClientArgs
from asyncnacos.protocol import Message, Request, Response, decode, encode
from asyncnacos.protocol._proto.payload_pb2 import Payload
from asyncnacos.protocol.messages.connection import (
    ConnectionSetupRequest,
    ConnectResetRequest,
    ErrorResponse,
    HealthCheckRequest,
    HealthCheckResponse,
    ServerCheckRequest,
    ServerCheckResponse,
    SetupAckRequest,
)
from asyncnacos.transport.address import Address
from asyncnacos.utils.latest import Latest

__all__ = ["PORT_OFFSET", "SERVER_ABILITIES", "FakeConnection", "FakeNacos", "Received", "client_args"]

PORT_OFFSET = 1000
"""The gRPC port offset that clients of a FakeNacos use."""

SERVER_ABILITIES: Mapping[str, bool] = MappingProxyType(
    {"supportPersistentInstanceByGrpc": True, "fuzzyWatch": True, "lock": True}
)
"""The abilities a 3.x server announces."""

R = TypeVar("R", bound=Response)
# A handler may answer with any message, as a faulty server may.
Handler = Callable[[Any, Mapping[str, str]], Message | Awaitable[Message]]


class Received(msgspec.Struct, frozen=True, kw_only=True):
    """A message the fake received.

    Attributes:
        message: The decoded message.
        headers: The headers of its Payload.
        via: `unary` for the request method, `stream` for the bidirectional stream.
        connection_id: The id of the connection it came on.
        client_ip: The `clientIp` of its Payload metadata.
    """

    message: Message
    headers: dict[str, str]
    via: Literal["unary", "stream"]
    connection_id: str
    client_ip: str = ""


class FakeConnection:
    """The server side of one set-up client stream.

    Attributes:
        connection_id: The id the fake gave the connection.
        setup: The ConnectionSetupRequest the client sent.
        closed: Set once the stream has ended, whichever side ended it.
    """

    def __init__(
        self,
        connection_id: str,
        setup: ConnectionSetupRequest,
        context: grpc.aio.ServicerContext,
        record: Callable[[Received], None],
    ) -> None:
        self.connection_id = connection_id
        self.setup = setup
        self.closed = anyio.Event()
        self._context = context
        self._record = record
        self._ids = itertools.count(1)
        self._replies: dict[str, asyncio.Future[Response]] = {}
        self._write_lock = anyio.Lock()
        self._dropped = anyio.Event()
        self._error = False

    async def push(self, request: Request[Any], *, timeout: float = 2.0) -> Response:
        """Push a request to the client and return its answer.

        Raises:
            TimeoutError: The client did not answer in time.
        """
        request = msgspec.structs.replace(request, request_id=f"push-{next(self._ids)}")
        reply = asyncio.get_running_loop().create_future()
        self._replies[request.request_id] = reply
        await self.send(request)
        with anyio.fail_after(timeout):
            return await reply

    async def send(self, request: Request[Any] | bytes) -> None:
        """Write a request, or the bytes of a Payload, on the stream without waiting for an answer."""
        async with self._write_lock:
            await self._context.write(request if isinstance(request, bytes) else encode(request))

    def drop(self, *, error: bool = False) -> None:
        """End the stream from the server side; the client sees it end normally, or fail with UNAVAILABLE."""
        self._error = error
        self._dropped.set()

    async def serve(self) -> None:
        """Read the stream until the client ends it or the fake drops it."""
        try:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(self._read, task_group.cancel_scope)
                await self._dropped.wait()
                task_group.cancel_scope.cancel()
            if self._error:
                await self._context.abort(grpc.StatusCode.UNAVAILABLE, "dropped")
        finally:
            self.closed.set()

    async def _read(self, scope: anyio.CancelScope) -> None:
        while (data := await self._context.read()) is not grpc.aio.EOF:
            assert isinstance(data, bytes)
            message, headers = decode(data)
            self._record(
                Received(
                    message=message,
                    headers=headers,
                    via="stream",
                    connection_id=self.connection_id,
                    client_ip=_client_ip(data),
                )
            )
            if isinstance(message, Response) and message.request_id in self._replies:
                self._replies.pop(message.request_id).set_result(message)
        scope.cancel()


class FakeNacos:
    """A Nacos gRPC server that answers the connection lifecycle and whatever a test scripts.

    By default it answers ServerCheckRequest and HealthCheckRequest, which `handle` may replace, negotiates
    abilities like a 2.2+ server, and answers a request from a connection whose stream is not set up with error
    301, as Nacos does. Every message the client sends is recorded in `received`.

    Attributes:
        address: The HTTP address of the fake; its gRPC port is `address.port + PORT_OFFSET`.
        negotiation: Whether the server check says that the server negotiates abilities.
        abilities: The ability table of the SetupAckRequest.
        refuse: Answer the server check with UNAVAILABLE, as a server that is down.
        acknowledge: Whether a negotiating server acknowledges the connection setup.
        received: Every message received, in order.

    Given `tls`, a `(private key, certificate chain)` pair of PEM bytes, it listens with TLS.
    """

    def __init__(
        self,
        *,
        negotiation: bool = True,
        abilities: Mapping[str, bool] = SERVER_ABILITIES,
        tls: tuple[bytes, bytes] | None = None,
    ) -> None:
        self.negotiation = negotiation
        self.abilities = dict(abilities)
        self.refuse = False
        self.acknowledge = True
        self.received: list[Received] = []
        self._count = Latest(0)
        self._handlers: dict[type[Request[Any]], Handler] = {HealthCheckRequest: _healthy}
        self._peers: dict[str, str] = {}
        self._live: dict[str, FakeConnection] = {}
        self._connections: Latest[tuple[FakeConnection, ...]] = Latest(())
        self._server = grpc.aio.server()
        self._server.add_generic_rpc_handlers(
            [
                grpc.method_handlers_generic_handler(
                    "Request", {"request": grpc.unary_unary_rpc_method_handler(self._unary)}
                ),
                grpc.method_handlers_generic_handler(
                    "BiRequestStream", {"requestBiStream": grpc.stream_stream_rpc_method_handler(self._stream)}
                ),
            ]
        )
        if tls is None:
            port = self._server.add_insecure_port("127.0.0.1:0")
        else:
            port = self._server.add_secure_port("127.0.0.1:0", grpc.ssl_server_credentials([tls]))
        self.address = Address("127.0.0.1", port - PORT_OFFSET)

    async def __aenter__(self) -> Self:
        await self._server.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self._server.stop(grace=None)
        self._connections.close()
        self._count.close()

    @property
    def connections(self) -> tuple[FakeConnection, ...]:
        """Every connection set up so far, in order."""
        return self._connections.value

    def handle(self, message_type: type[Request[R]], handler: Handler) -> None:
        """Answer the unary requests of one type with `handler(request, headers)`, sync or async.

        The fake stamps the response with the request id. A handler replaces the default one of its type.
        """
        self._handlers[message_type] = handler

    async def requested(self, message_type: type[Message], count: int = 1, *, timeout: float = 2.0) -> None:
        """Wait until `count` messages of `message_type` have been received in total, refused ones included."""
        with anyio.fail_after(timeout):
            async with aclosing(aiter(self._count)) as counts:
                async for _ in counts:
                    if sum(isinstance(item.message, message_type) for item in self.received) >= count:
                        return
        raise AssertionError("FakeNacos stopped")

    def received_types(self) -> list[str]:
        """Return the type names of the received messages, in order."""
        return [type(item.message).__name__ for item in self.received]

    async def connected(self, count: int = 1, *, timeout: float = 2.0) -> FakeConnection:
        """Wait until `count` connections have been set up in total and return the last of them."""
        with anyio.fail_after(timeout):
            async with aclosing(aiter(self._connections)) as values:
                async for connections in values:
                    if len(connections) >= count:
                        return connections[count - 1]
        raise AssertionError("FakeNacos stopped")

    def reset_to(self) -> ConnectResetRequest:
        """Build the ConnectResetRequest that sends a client to this fake."""
        return ConnectResetRequest(server_ip=self.address.host, server_port=str(self.address.port))

    def _record(self, received: Received) -> None:
        self.received.append(received)
        self._count.publish(len(self.received))

    def _connection_id(self, context: grpc.aio.ServicerContext) -> str:
        # The peer names the HTTP/2 connection that the unary calls and the stream of a client share.
        return self._peers.setdefault(context.peer(), f"conn-{len(self._peers) + 1}")

    async def _unary(self, data: bytes, context: grpc.aio.ServicerContext) -> bytes:
        connection_id = self._connection_id(context)
        message, headers = decode(data)
        assert isinstance(message, Request)
        self._record(
            Received(
                message=message, headers=headers, via="unary", connection_id=connection_id, client_ip=_client_ip(data)
            )
        )
        if isinstance(message, ServerCheckRequest) and self.refuse:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "refused")
        response = self._answer(message, headers, connection_id)
        if inspect.isawaitable(response):
            response = await response
        return encode(msgspec.structs.replace(response, request_id=message.request_id))

    def _answer(
        self, message: Request[Any], headers: Mapping[str, str], connection_id: str
    ) -> Message | Awaitable[Message]:
        if isinstance(message, ServerCheckRequest) and ServerCheckRequest not in self._handlers:
            return ServerCheckResponse(connection_id=connection_id, support_ability_negotiation=self.negotiation)
        if isinstance(message, ServerCheckRequest):
            return self._handlers[ServerCheckRequest](message, headers)
        if connection_id not in self._live:
            return ErrorResponse(result_code=500, error_code=301, message="Connection is unregistered.")
        handler = self._handlers.get(type(message))
        if handler is None:
            return ErrorResponse(result_code=500, error_code=302, message="RequestHandler Not Found")
        return handler(message, headers)

    async def _stream(self, requests: object, context: grpc.aio.ServicerContext) -> None:
        connection_id = self._connection_id(context)
        data = await context.read()
        assert isinstance(data, bytes)
        setup, headers = decode(data)
        assert isinstance(setup, ConnectionSetupRequest)
        self._record(
            Received(
                message=setup, headers=headers, via="stream", connection_id=connection_id, client_ip=_client_ip(data)
            )
        )
        connection = FakeConnection(connection_id, setup, context, self._record)
        self._live[connection_id] = connection
        self._connections.publish((*self._connections.value, connection))
        if self.negotiation and self.acknowledge and setup.ability_table is not None:
            await connection.send(SetupAckRequest(ability_table=self.abilities))
        try:
            await connection.serve()
        finally:
            del self._live[connection_id]


def client_args(nacos: FakeNacos, *, namespace: str = "") -> ClientArgs:
    """Return the arguments of a client of `nacos`, which every client constructor takes."""
    return {"servers": [str(nacos.address)], "namespace": namespace, "grpc_port_offset": PORT_OFFSET, "timeout": 2.0}


def _client_ip(data: bytes) -> str:
    return Payload.FromString(data).metadata.clientIp


def _healthy(request: HealthCheckRequest, headers: Mapping[str, str]) -> Response:
    return HealthCheckResponse()
