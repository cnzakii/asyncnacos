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
    """A client for the MCP registry of Nacos. Needs Nacos 3.

    `publish` creates a version of an MCP server, and `register` adds the address of a process that serves it. `get`
    and `subscribe` tell you where to connect. To connect and call tools, use an MCP library.

    The client works only inside its `async with` block; outside it, methods raise RuntimeError. You can enter it
    again after the block has ended. The client reconnects by itself, restores its registrations and subscriptions,
    and logs background errors.

    Calling Nacos or entering a block can raise UnavailableError, UnansweredError, AuthError or ServerError; see
    `asyncnacos.exceptions`.
    """

    def __init__(self, *, namespace: str = "", **kwargs: Unpack[ConnectionArgs]) -> None:
        """Check the arguments. The client connects when its block starts.

        Args:
            namespace: The namespace id. Empty means the public namespace.
            **kwargs: See `ConnectionArgs`. There is no `storage`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._settings = Settings.from_connection_args(namespace, **kwargs)
        self._entry = SingleEntry("McpRegistryClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect to a server, within the timeout.

        Raises:
            RuntimeError: The client is already open.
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
        """Read an MCP server, or return None if the name or version does not exist.

        Args:
            name: The name of the MCP server.
            version: The version. None means the latest; see `publish`.

        Raises:
            ValueError: `name` or `version` is invalid.
            UnsupportedError: The server is Nacos 2, which has no MCP registry.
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
        """Publish a new version of an MCP server. A published version cannot be changed.

        Publish from one place, such as a deployment step, not from every replica. Nacos does not guard against
        publishes at the same time: they can overwrite or duplicate the definition.

        Nacos 3.3.1 gives false errors: some minutes after its first start, about one publish in seven raises a
        ServerError (code 500) although it worked. The message is
        `MCP serving Manifest does not match lifecycle desired state` or `MCP Server content does not exist`.
        Publishing the version again raises ConflictError.

        Args:
            name: ASCII letters, digits and `-_/.`, at most 50.
            version: ASCII letters, digits and `_-.:`. Others are refused, such as `1.0.0+build`:
                Nacos would store them and never find them again.
            description: What the server is for.
            tools: JSON objects of the MCP protocol with at least `name` and `inputSchema`, for example from
                `model_dump(by_alias=True)`. Nacos 3.0 and 3.1 keep only these two and `description`; 3.2 and 3.3
                also keep `outputSchema`, `annotations` and `_meta`. None keeps `title`.
            path: The path of the MCP endpoint in each process.
            transport: The MCP transport that the processes serve.
            latest: On Nacos 3.3, whether this becomes the latest version; the first one always does. On 3.0 to 3.2
                this has no effect: the version published last is the latest.

        Raises:
            ValueError: An argument is invalid, or a tool lacks `name` or `inputSchema`.
            ConflictError: The version already exists.
            UnansweredError: The version may have been created.
            UnsupportedError: The server is Nacos 2, which has no MCP registry.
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
        # The server looks for the version and then writes it, without a lock, so publishes at once may all succeed; see
        # alibaba/nacos@3.3.1:ai/src/main/java/com/alibaba/nacos/ai/service/mcp/McpClientApplicationService.java:170
        # Once 3.3.1 has moved its MCP servers to its newer storage, it reads back what it wrote, and fails when the
        # read does not show it yet; see
        # alibaba/nacos@3.3.1:ai/src/main/java/com/alibaba/nacos/ai/service/mcp/McpLifecycleOperationService.java:1272
        try:
            # A release that a server handled would fail when sent again, for a version that it created.
            await opened.rpc.request(request, resource=resource(opened.namespace, key), idempotent=False)
        except ServerError as exc:
            if exc.code != _EXISTS:
                raise
            raise ConflictError(exc.message, code=exc.code) from exc

    def register(self, name: str, ip: str, port: int, *, version: str) -> AbstractAsyncContextManager[None]:
        """Register the address of an MCP server process while the `async with` block runs.

        Clients connect as soon as they read the address: open the block once the process accepts connections, and
        leave it before the process stops.

        The address is registered again after a reconnection, and removed when the block ends, also by an exception
        or a cancellation. If entering times out, the registration is undone.

        Args:
            name: The name of the MCP server.
            ip: An IPv4 or IPv6 address, not a host name.
            port: From 1 to 65535.
            version: The version that the process serves, already published.

        Raises:
            ValueError: An argument is invalid.
            RuntimeError: This client already has an open block for the name and version.
            UnsupportedError: The server is Nacos 2, which has no MCP registry.
            ServerError: The server refused, for example because the version is not published.
        """
        # The version is required: without one the server looks up the latest on each request, so a reconnection could
        # register the process for another version than the one it serves.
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
        """Follow an MCP server while the `async with` block runs.

        The client checks Nacos every 10 seconds; if a check fails, you keep the last value. The iterator yields the
        current value, then the new one after each change. It yields None while the name or version does not exist.
        A slow reader skips to the latest value. The iteration ends when the client closes. A timeout around `anext`
        ends only that wait and loses nothing.

        After a restart of Nacos, `endpoints` may be empty until the processes have registered again.

        Args:
            name: The name of the MCP server.
            version: The version. None follows the latest; see `publish`.

        Raises:
            ValueError: `name` or `version` is invalid.
            UnsupportedError: The server is Nacos 2. Also raised while iterating, after a reconnection to such a
                server.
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
