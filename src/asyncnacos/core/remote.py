"""Remote, the way of a service client to the servers, open_remote, which opens it, and is_healthy."""

from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager

from asyncnacos.exceptions import NacosError
from asyncnacos.protocol import Module, Resource
from asyncnacos.protocol.messages.connection import HealthCheckRequest
from asyncnacos.transport.address import Address
from asyncnacos.transport.grpc import connect_grpc
from asyncnacos.transport.http.httpx import HttpxTransport
from asyncnacos.transport.rpc import PushHandler, Rpc
from asyncnacos.utils.background import background
from asyncnacos.utils.failure import report_failure
from asyncnacos.utils.latest import Latest

from .args import Settings

__all__ = ["Remote", "is_healthy", "open_remote"]


class Remote:
    """The way of one service client to the servers, valid while its `open_remote` context is open.

    Attributes:
        rpc: The gRPC requests of the service module and their sessions.
    """

    def __init__(self, rpc: Rpc) -> None:
        self.rpc = rpc


@asynccontextmanager
async def open_remote(
    module: Module, settings: Settings, *, handle: PushHandler, labels: Mapping[str, str] | None = None
) -> AsyncGenerator[Remote]:
    """Open everything a service client needs to reach the servers, in order, and close it in reverse.

    The order is the server list, the authentication session with its HTTP transport, then the gRPC connection
    of `module`. An HTTP transport that the authentication needs and `settings` does not give is created here and
    closed on exit. A failure or a cancellation while opening closes what was already open.

    Args:
        module: The service module of the gRPC connection.
        settings: The validated arguments of the client.
        handle: Answers the pushes of the service; it must not await I/O.
        labels: Extra labels of the connection setup, such as `AppName`.

    Yields:
        The way to the servers.

    Raises:
        UnavailableError: The server list could not be obtained, or no server was ready within the timeout.
        AuthError: The server refused the credentials.
        ServerError: The login failed otherwise.
    """
    scheme = settings.http_scheme
    if scheme is None:
        scheme = "http" if settings.tls is None else "https"
    async with AsyncExitStack() as stack:
        lists = await stack.enter_async_context(settings.servers.watch())
        servers: Latest[Sequence[Address]] = Latest(await anext(lists))
        stack.callback(servers.close)
        await stack.enter_async_context(background(_follow, lists, servers))
        signer = None
        if settings.auth is not None:
            transport = settings.http
            if transport is None:
                transport = await stack.enter_async_context(HttpxTransport(tls=settings.tls))
            signer = await stack.enter_async_context(
                settings.auth.login(
                    transport,
                    lambda: servers.value,
                    scheme=scheme,
                    context_path=settings.context_path,
                    timeout=settings.timeout,
                    backoff=settings.backoff,
                )
            )
        rpc = await stack.enter_async_context(
            connect_grpc(
                module=module,
                servers=servers,
                handle=handle,
                signer=signer,
                namespace=settings.namespace,
                tls=settings.tls,
                timeout=settings.timeout,
                backoff=settings.backoff,
                port_offset=settings.grpc_port_offset,
                labels=labels,
            )
        )
        yield Remote(rpc)


async def _follow(lists: AsyncIterator[Sequence[Address]], servers: Latest[Sequence[Address]]) -> None:
    try:
        async for addresses in lists:
            servers.publish(addresses)
    except Exception as exc:
        # A source keeps its last list on failures of its own, so an iterator that raised has ended for good.
        report_failure(exc, "follow the server list; keeping the last one")


async def is_healthy(rpc: Rpc, module: Module) -> bool:
    """Return whether a server answers a health check on the connection of `module` within the timeout of `rpc`."""
    try:
        await rpc.request(HealthCheckRequest(), resource=Resource(module=module))
    except NacosError:
        return False
    return True
