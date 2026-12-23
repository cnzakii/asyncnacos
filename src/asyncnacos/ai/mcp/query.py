"""query, the read of an MCP server, and what it makes of the answer."""

from asyncnacos.exceptions import ServerError, UnsupportedError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.abilities import MCP
from asyncnacos.protocol.messages import mcp as wire
from asyncnacos.transport.rpc import Rpc, Session

from .models import McpEndpoint, McpServerInfo, ServerKey

__all__ = ["NOT_FOUND", "TRANSPORTS", "UNSUPPORTED", "query", "query_on", "resource", "server_info"]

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
        # The server orders them differently from one answer to the next.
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


async def query_on(rpc: Rpc, namespace: str, key: ServerKey, session: Session) -> McpServerInfo | None:
    """Read an MCP server on `session` alone, for those who follow it; see `query`.

    Raises:
        UnsupportedError: The server of the session has no MCP registry.
    """
    if not session.abilities.get(MCP, False):
        raise UnsupportedError(UNSUPPORTED)
    return await query(rpc, namespace, key, session=session)


def _endpoint(info: wire.McpEndpointInfo) -> McpEndpoint:
    scheme = info.protocol if info.protocol in _SCHEMES else "https" if info.port in _TLS_PORTS else "http"
    return McpEndpoint(
        scheme=scheme, host=info.address or "", port=info.port, path=info.path or "", headers=tuple(info.headers or ())
    )
