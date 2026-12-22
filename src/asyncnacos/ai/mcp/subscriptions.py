"""Subscriptions, the MCP servers that subscriptions follow, and the read of an MCP server."""

from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from asyncnacos.core.shared import SharedEntries
from asyncnacos.exceptions import ServerError, UnsupportedError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.abilities import MCP
from asyncnacos.protocol.messages import mcp as wire
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

from .models import McpEndpoint, McpServerInfo, ServerKey

__all__ = ["NOT_FOUND", "REFRESH", "TRANSPORTS", "UNSUPPORTED", "Subscriptions", "query", "resource", "server_info"]

REFRESH = 10.0
"""Seconds between two reads of a followed MCP server, as the official client reads it; see
alibaba/nacos@3.3.1:api/src/main/java/com/alibaba/nacos/api/ai/constant/AiConstants.java:167
"""

UNSUPPORTED = "The server does not support the MCP registry, which needs Nacos 3.0 or later"

NOT_FOUND = 404
"""The error code of a request that names an MCP server or a version that does not exist."""

TRANSPORTS = {"mcp-streamable": "streamable-http", "mcp-sse": "sse"}
"""The MCP transports, by what Nacos calls them."""

# The group of every AI request, for the signers: the server has none for MCP servers; see
# alibaba/nacos@3.3.1:client/src/main/java/com/alibaba/nacos/client/ai/remote/AiGrpcClient.java:1277
_GROUP = "DEFAULT_GROUP"
_SCHEMES = ("http", "https")
_TLS_PORTS = (443, 8443)


def resource(namespace: str, key: ServerKey) -> Resource:
    """Return what a request on an MCP server acts on."""
    return Resource(module="ai", namespace=namespace, group=_GROUP, name=key.name)


def server_info(key: ServerKey, detail: wire.McpServerDetailInfo) -> McpServerInfo:
    """Return an MCP server as the server sent it for `key`."""
    tools = detail.tool_spec or wire.McpToolSpecification()
    version = detail.version_detail or wire.ServerVersionDetail()
    protocol = detail.front_protocol or detail.protocol or ""
    endpoints = [_endpoint(each) for each in detail.frontend_endpoints or detail.backend_endpoints or ()]
    return McpServerInfo(
        name=detail.name or key.name,
        version=version.version or key.version or "",
        description=detail.description or "",
        transport=TRANSPORTS.get(protocol, protocol),
        tools=tuple(tools.tools or ()),
        enabled=detail.enabled,
        disabled_tools=frozenset(name for name, meta in (tools.tools_meta or {}).items() if not meta.enabled),
        endpoints=tuple(sorted(endpoints, key=lambda each: (each.host, each.port, each.path, each.scheme))),
    )


async def query(rpc: Rpc, namespace: str, key: ServerKey, *, session: Session | None = None) -> McpServerInfo | None:
    """Read an MCP server from the server; None when it, or the version, does not exist.

    Args:
        rpc: The transport.
        namespace: The namespace of the client.
        key: The MCP server.
        session: The session to read on alone, or None for any; see `Rpc.request`.

    Raises:
        UnavailableError: No server answered.
        AuthError: The server refused the permission.
        ServerError: The server answered with another failure.
    """
    request = wire.QueryMcpServerRequest(namespace_id=namespace, mcp_name=key.name, version=key.version)
    try:
        response = await rpc.request(request, resource=resource(namespace, key), session=session)
    except ServerError as exc:
        if exc.code == NOT_FOUND:
            return None
        raise
    detail = response.mcp_server_detail_info
    return None if detail is None else server_info(key, detail)


def _endpoint(info: wire.McpEndpointInfo) -> McpEndpoint:
    scheme = info.protocol if info.protocol in _SCHEMES else "https" if info.port in _TLS_PORTS else "http"
    return McpEndpoint(
        scheme=scheme, host=info.address or "", port=info.port, path=info.path or "", headers=tuple(info.headers or ())
    )


class Subscriptions:
    """The followed MCP servers of a client.

    The server pushes nothing of an MCP server, so a followed one is read every `interval` seconds, and on each
    new session; see Reconciler, which also retries the reads that fail. Subscriptions of one MCP server and
    version share those reads, which the first of them starts and the last ends; the server holds nothing for
    them, so ending sends nothing. Each read that differs from the value held is published to the
    subscriptions, a server that does not exist as None. A session whose server has no MCP registry ends them
    with UnsupportedError; a subscription that starts afterwards starts afresh.
    """

    def __init__(
        self, rpc: Rpc, *, namespace: str, backoff: Backoff, timeout: float, interval: float = REFRESH
    ) -> None:
        """Prepare to subscribe; nothing is sent until a subscription starts.

        Args:
            rpc: The transport.
            namespace: The namespace of the requests, `public` for the public one.
            backoff: The delays between failed reads in the background.
            timeout: Seconds that the first subscription of an MCP server waits for its first read.
            interval: Seconds between two reads of a followed MCP server.
        """
        self._rpc = rpc
        self._namespace = namespace
        # The EntryLifecycle of the followed servers is the object itself, which ends the entries no session can read.
        self._shared: SharedEntries[ServerKey, Latest[McpServerInfo | None]] = SharedEntries(
            self,
            action="read the followed MCP servers",
            release="stop following the MCP servers",
            backoff=backoff,
            timeout=timeout,
            interval=interval,
        )

    def create(self, key: ServerKey) -> Latest[McpServerInfo | None]:
        """Return the value of a newly followed MCP server; see `EntryLifecycle.create`."""
        return Latest(None)

    async def open(
        self, key: ServerKey, value: Latest[McpServerInfo | None], settled: Callable[[], Awaitable[None]]
    ) -> None:
        """Wait for the first read of the MCP server; see `EntryLifecycle.open`."""
        await settled()

    async def sync(self, session: Session, key: ServerKey, value: Latest[McpServerInfo | None] | None) -> None:
        """Read a followed MCP server on `session` and publish it if it changed; see `EntryLifecycle.sync`.

        Raises:
            UnsupportedError: The server of the session has no MCP registry, which ended the subscriptions.
        """
        if value is None:
            # The server holds nothing for a reader, so there is nothing to release.
            return
        if not session.abilities.get(MCP, False):
            # Retrying cannot help: its readers get the reason.
            error = UnsupportedError(UNSUPPORTED)
            value.close(error)
            self._shared.end(key, value, error)
            raise error
        info = await query(self._rpc, self._namespace, key, session=session)
        if info != value.value:
            value.publish(info)

    @asynccontextmanager
    async def subscribe(self, key: ServerKey) -> AsyncGenerator[AsyncIterator[McpServerInfo | None]]:
        """Follow `key` while the block runs; see `McpRegistryClient.subscribe`."""
        async with self._shared.join(key) as latest:
            yield aiter(latest)

    async def serve(self, session: Session) -> None:
        """Read the followed MCP servers on `session` until cancelled."""
        await self._shared.serve(session)

    def close(self) -> None:
        """End the iteration of every subscription, as the client closes."""
        for latest in self._shared.values():
            latest.close()
