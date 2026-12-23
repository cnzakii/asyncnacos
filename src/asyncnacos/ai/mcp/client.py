"""McpRegistryClient, the client of the MCP registry of Nacos."""

import ipaddress
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from functools import partial
from types import TracebackType
from typing import Annotated, Any, Literal, Self

import msgspec

from asyncnacos.core.args import ConnectionArgs, Settings, Unpack
from asyncnacos.core.polled import Polled
from asyncnacos.core.remote import is_healthy, open_remote
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import ConflictError, ServerError, UnsupportedError
from asyncnacos.protocol import PUBLIC_NAMESPACE, Request, Response
from asyncnacos.protocol.abilities import MCP
from asyncnacos.protocol.messages import mcp as wire
from asyncnacos.transport.rpc import Rpc
from asyncnacos.utils.background import background
from asyncnacos.utils.single import SingleEntry

from .models import McpServerInfo, ServerKey, ServerName, Version
from .query import TRANSPORTS, UNSUPPORTED, query, query_on, resource
from .registrations import Registrations

__all__ = ["McpRegistryClient"]

_EXISTS = 409
_PROTOCOLS = {transport: protocol for protocol, transport in TRANSPORTS.items()}


class _Publication(msgspec.Struct, frozen=True, kw_only=True):
    name: ServerName
    version: Version
    description: str
    path: str
    transport: Literal["streamable-http", "sse"]
    latest: bool


class _Registration(msgspec.Struct, frozen=True, kw_only=True):
    name: ServerName
    version: Version
    ip: str
    port: Annotated[int, msgspec.Meta(ge=1, le=65535)]


class _Open(msgspec.Struct, frozen=True):
    rpc: Rpc
    namespace: str
    registrations: Registrations
    subscriptions: Polled[ServerKey, McpServerInfo]


class McpRegistryClient:
    """A client of the MCP registry of Nacos, open while its `async with` block runs.

    Nacos keeps, for each name and version of an MCP server, a definition, which is its description, its
    transport and its tools, and the addresses of the processes that serve it. A process that serves one
    publishes the definition with `publish` and keeps its address there with `register`; a program that calls
    one finds where to connect with `get` or `subscribe`. The client speaks to Nacos alone: connecting to an
    MCP server and calling its tools is the work of an MCP library.

    The MCP registry needs Nacos 3; on Nacos 2 every method raises UnsupportedError. The client keeps no local
    copy of what it reads, so it takes no `storage`.

    Entering connects to a server and starts the background work: keeping the registered addresses on each
    session and reading the followed MCP servers. Leaving ends every subscription and closes the connection,
    with which the server drops the addresses of the client. Background failures are logged and retried, never
    raised into the block.

    Calling a method outside the block raises RuntimeError. One block may be open at a time: entering the client
    while it is open raises RuntimeError, and entering it again after its block has left reconnects.
    """

    def __init__(self, *, namespace: str = "", **kwargs: Unpack[ConnectionArgs]) -> None:
        """Validate the arguments; nothing connects until the client is entered.

        Args:
            namespace: The namespace id, empty (the default) for the public one; letters, digits and `_-.:` only.
            **kwargs: The arguments every client takes; see `ConnectionArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range; `storage`, which
                other clients take, is unknown here.
        """
        self._settings = Settings.from_connection_args(namespace, **kwargs)
        self._entry = SingleEntry("McpRegistryClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect and start the background work.

        Raises:
            UnavailableError: No server was ready within the timeout.
            AuthError: The server refused the credentials.
            ServerError: The login failed otherwise.
            RuntimeError: The client is open already.
        """
        settings = self._settings
        namespace = settings.namespace or PUBLIC_NAMESPACE
        async with AsyncExitStack() as stack:
            stack.enter_context(self._entry)
            stack.callback(setattr, self, "_open", None)
            rpc = await stack.enter_async_context(open_remote("ai", settings, handle=_handle))
            registrations = Registrations(rpc, namespace=namespace, backoff=settings.backoff, timeout=settings.timeout)
            subscriptions = Polled(
                partial(query_on, rpc, namespace),
                action="read the followed MCP servers",
                backoff=settings.backoff,
                timeout=settings.timeout,
            )
            self._open = _Open(rpc, namespace, registrations, subscriptions)
            stack.callback(subscriptions.close)
            await stack.enter_async_context(background(each_session, rpc, registrations.serve))
            await stack.enter_async_context(background(each_session, rpc, subscriptions.serve))
            self._stack = stack.pop_all()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self._stack.__aexit__(exc_type, exc, traceback)

    async def get(self, name: str, *, version: str | None = None) -> McpServerInfo | None:
        """Return an MCP server, asking the server each time.

        Args:
            name: The name of the MCP server.
            version: The version, or None (the default) for the latest, which is the server's to tell; see
                `publish`.

        Returns:
            The MCP server, or None when the name, or the version, does not exist.

        Raises:
            ValueError: `name` or `version` is invalid.
            UnsupportedError: The server has no MCP registry, as Nacos 2.
            UnavailableError: No server answered.
            AuthError: The server refused the permission.
            ServerError: The server answered with another failure.
        """
        key = _key(name, version)
        opened = self._opened
        await _check_supported(opened.rpc)
        return await query(opened.rpc, opened.namespace, key)

    async def publish(
        self,
        name: str,
        *,
        version: str,
        description: str = "",
        tools: Sequence[Mapping[str, Any]] = (),
        path: str = "/mcp",
        transport: Literal["streamable-http", "sse"] = "streamable-http",
        latest: bool = False,
    ) -> None:
        """Publish the definition of a new version of an MCP server; one that exists is refused, not overwritten.

        The first version of a name is its latest, whatever `latest` says. On Nacos 3.3, a version that follows
        is not what `get` and `subscribe` return without a version, unless it is published with `latest`: the
        server goes on answering them with the latest before it. Nacos 3.0 to 3.2 answer them with the version
        published last, whatever `latest` says.

        Publish a version from one place, such as a step of its deployment, and not from each replica as it starts.
        The server looks for the version and then writes it, without a lock, so of several publishes at once more
        than one may succeed, and they overwrite or duplicate the definition; see
        alibaba/nacos@3.3.1:ai/src/main/java/com/alibaba/nacos/ai/service/mcp/McpClientApplicationService.java:170

        A publish that the connection fails on is not sent again: the server may have created the version, and
        would then refuse the second one as a conflict.

        Nacos 3.3.1, once it has moved its MCP servers to its newer storage some minutes after its first start,
        answers about one publish in seven that it carried out with a ServerError of code 500, which says
        `MCP serving Manifest does not match lifecycle desired state` or `MCP Server content does not exist`: it
        reads back what it wrote and fails when the read does not show it yet, see
        alibaba/nacos@3.3.1:ai/src/main/java/com/alibaba/nacos/ai/service/mcp/McpLifecycleOperationService.java:1272
        The version is there all the same, so publishing it again raises ConflictError, and a `get` of it in the
        same few milliseconds may fail likewise.

        Args:
            name: The name of the MCP server: letters, digits and `-_/.`; the server refuses more than 50.
            version: The version, which must not exist yet: letters, digits and `_-.:`. SemVer build metadata,
                as in `1.0.0+build`, is not possible: the server would take it and never find it again.
            description: What the MCP server is for.
            tools: The tools, each as the JSON object of the MCP protocol, with `name` and `inputSchema` at
                least, such as the `model_dump(by_alias=True)` of a tool of an MCP library. They are sent as
                they are, and Nacos keeps the fields it knows.
            path: The path of the MCP endpoint of each process, which `McpEndpoint.path` then is.
            transport: The MCP transport that the processes serve.
            latest: Whether `get` and `subscribe` return this version from now on when asked for none, on
                Nacos 3.3.

        Raises:
            ValueError: An argument is invalid, or a tool lacks `name` or `inputSchema`, as one spelled
                `input_schema` does.
            ConflictError: The version exists already.
            UnsupportedError: The server has no MCP registry, as Nacos 2.
            UnavailableError: No server answered: as UnansweredError when the request was sent, so that the
                version may exist.
            AuthError: The server refused the permission.
            ServerError: The server refused the definition otherwise.
        """
        publication = msgspec.convert(
            {
                "name": name,
                "version": version,
                "description": description,
                "path": path,
                "transport": transport,
                "latest": latest,
            },
            _Publication,
        )
        for index, tool in enumerate(tools):
            named = isinstance(tool, Mapping) and isinstance(tool.get("name"), str)
            if not named or not isinstance(tool.get("inputSchema"), Mapping):
                raise ValueError(
                    f"`tools[{index}]` needs a `name` and an `inputSchema`, spelled as the MCP protocol spells them"
                )
        opened = self._opened
        await _check_supported(opened.rpc)
        protocol = _PROTOCOLS[publication.transport]
        request = wire.ReleaseMcpServerRequest(
            namespace_id=opened.namespace,
            mcp_name=publication.name,
            server_specification=wire.McpServerBasicInfo(
                name=publication.name,
                protocol=protocol,
                front_protocol=protocol,
                description=publication.description,
                version_detail=wire.ServerVersionDetail(version=publication.version, is_latest=publication.latest),
                remote_server_config=wire.McpServerRemoteServiceConfig(export_path=publication.path),
            ),
            tool_specification=wire.McpToolSpecification(tools=[dict(tool) for tool in tools]),
        )
        key = ServerKey(name=publication.name, version=publication.version)
        try:
            # A release that a server handled would fail when sent again, for a version that it created.
            await opened.rpc.request(request, resource=resource(opened.namespace, key), idempotent=False)
        except ServerError as exc:
            if exc.code != _EXISTS:
                raise
            raise ConflictError(exc.message, code=exc.code) from exc

    def register(self, name: str, ip: str, port: int, *, version: str) -> AbstractAsyncContextManager[None]:
        """Keep the address of a process that serves an MCP server registered while the context is open.

        Open the block once the process listens, since clients connect to the address as soon as they read it, and
        leave it before the process stops listening.
        The address is registered again after each reconnection, and the server drops it when the connection
        closes. The version is required: without one the server would look up the latest on each request, so a
        reconnection could register the process for another version than the one it serves.

        A connection holds one address of each version of an MCP server, and a second one would replace the
        first on the server, so one block may be open at a time for a name and a version.

        Entering the block and leaving it normally wait up to the timeout for the server to take the change;
        leaving then leaves the rest to the background. Leaving by an exception or a cancellation leaves the
        change to the background at once.

        Args:
            name: The name of the MCP server.
            ip: The IPv4 or IPv6 address that clients reach the process at; the server refuses a host name.
            port: The port, from 1 to 65535.
            version: The version that the process serves, which must be published.

        Raises:
            ValueError: `name`, `ip`, `port` or `version` is invalid, on calling.
            RuntimeError: On entering, a block of the name and version is open already.
            UnsupportedError: On entering, the server has no MCP registry, as Nacos 2.
            UnavailableError: On entering, no server answered within the timeout: as UnansweredError when the
                registration was sent, which is taken back in the background if it reached the server.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server refused the registration, such as for a version that is not
                published.
        """
        registration = msgspec.convert({"name": name, "version": version, "ip": ip, "port": port}, _Registration)
        try:
            ipaddress.ip_address(registration.ip)
        except ValueError:
            raise ValueError(f"Expected an IPv4 or IPv6 address, got {ip!r} - at `$.ip`") from None
        key = ServerKey(name=registration.name, version=registration.version)
        return self._opened.registrations.register(key, registration.ip, registration.port)

    def subscribe(
        self, name: str, *, version: str | None = None
    ) -> AbstractAsyncContextManager[AsyncIterator[McpServerInfo | None]]:
        """Follow an MCP server while the context is open.

        The server pushes nothing of an MCP server, so the client reads it every 10 seconds. The iterator yields
        the current value first, then each value that differs from the last one, whatever the order of its
        endpoints, and None while the name, or the version, does not exist. After a restart of the server the
        endpoints may be empty until the processes have registered again and the next read finds them. A reader that falls behind skips to
        the latest value. The iteration ends when the client closes. A wait for the next value that is
        cancelled, as by a timeout, loses nothing, and the iteration goes on.

        Subscriptions of one name and version share their reads. A read that fails is retried in the
        background, and the iteration keeps the last value meanwhile. If the client reconnects to a server
        without an MCP registry, the iteration raises.

        Args:
            name: The name of the MCP server.
            version: The version, or None (the default) for the latest, whichever it is at each read; see `get`.

        Raises:
            ValueError: `name` or `version` is invalid, on calling.
            UnsupportedError: On entering, the server has no MCP registry, as Nacos 2; while iterating, the
                client reconnected to such a server.
            UnavailableError: On entering, no server answered within the timeout.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server answered with another failure.
        """
        return self._opened.subscriptions.subscribe(_key(name, version))

    async def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return await is_healthy(self._opened.rpc, "ai")

    def __repr__(self) -> str:
        return f"McpRegistryClient(namespace={self._settings.namespace!r})"

    @property
    def _opened(self) -> _Open:
        if self._open is None:
            raise RuntimeError("McpRegistryClient works only inside its async with block")
        return self._open


def _key(name: str, version: str | None) -> ServerKey:
    return msgspec.convert({"name": name, "version": version}, ServerKey)


async def _check_supported(rpc: Rpc) -> None:
    if not (await rpc.abilities()).get(MCP, False):
        raise UnsupportedError(UNSUPPORTED)


async def _handle(request: Request[Any]) -> Response | None:
    # The server pushes nothing of the MCP registry.
    return None
