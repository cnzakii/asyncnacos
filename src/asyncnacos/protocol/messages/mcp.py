"""Messages of the MCP registry of the AI service."""

from typing import Any, TypeVar

import msgspec

from .base import Request, Response

__all__ = [
    "McpEndpointInfo",
    "McpServerBasicInfo",
    "McpServerDetailInfo",
    "McpServerEndpointRequest",
    "McpServerEndpointResponse",
    "McpServerRemoteServiceConfig",
    "McpToolMeta",
    "McpToolSpecification",
    "QueryMcpServerRequest",
    "QueryMcpServerResponse",
    "ReleaseMcpServerRequest",
    "ReleaseMcpServerResponse",
    "ServerVersionDetail",
]

R = TypeVar("R", bound=Response)


class ServerVersionDetail(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """One version of an MCP server; its JSON names are in snake case, unlike the rest.

    Attributes:
        version: The version.
        release_date: When the version was released, as the server wrote it.
        is_latest: Whether a query without a version returns this one; None is false for a release.
    """

    version: str | None = None
    release_date: str | None = None
    is_latest: bool | None = None


class McpServerRemoteServiceConfig(msgspec.Struct, frozen=True, kw_only=True, rename="camel", omit_defaults=True):
    """How the processes of an MCP server are reached.

    Attributes:
        export_path: The path of the MCP endpoint of each process.
    """

    export_path: str | None = None


class McpServerBasicInfo(msgspec.Struct, frozen=True, kw_only=True, rename="camel", omit_defaults=True):
    """The definition of an MCP server without its tools, as a release sends it.

    Attributes:
        name: The name.
        protocol: The transport of the processes, such as `mcp-streamable` or `mcp-sse`.
        front_protocol: The transport that clients connect with.
        description: What the server is for.
        version_detail: The version.
        remote_server_config: How the processes are reached.
    """

    name: str | None = None
    protocol: str | None = None
    front_protocol: str | None = None
    description: str | None = None
    version_detail: ServerVersionDetail | None = None
    remote_server_config: McpServerRemoteServiceConfig | None = None


class McpToolMeta(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """What Nacos keeps of one tool beside its definition.

    Attributes:
        enabled: Whether the tool is offered.
    """

    enabled: bool = True


class McpToolSpecification(msgspec.Struct, frozen=True, kw_only=True, rename="camel", omit_defaults=True):
    """The tools of an MCP server.

    Attributes:
        tools: The tools, each the JSON object of the MCP protocol.
        tools_meta: What Nacos keeps of each tool, by its name.
    """

    tools: list[dict[str, Any]] | None = None
    tools_meta: dict[str, McpToolMeta] | None = None


class McpEndpointInfo(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """One address that an MCP server is reached at.

    Attributes:
        protocol: The scheme, when the server knows it.
        address: The host.
        port: The port.
        path: The path of the MCP endpoint.
        headers: Descriptions of the headers that a client sends.
    """

    protocol: str | None = None
    address: str | None = None
    port: int = 0
    path: str | None = None
    headers: list[dict[str, Any]] | None = None


class McpServerDetailInfo(McpServerBasicInfo, frozen=True):
    """An MCP server as a query returns it.

    Attributes:
        enabled: Whether the MCP server is switched on.
        backend_endpoints: The addresses of the registered processes.
        frontend_endpoints: The addresses that clients connect to instead, when the definition names any.
        tool_spec: The tools.
    """

    enabled: bool = True
    backend_endpoints: list[McpEndpointInfo] | None = None
    frontend_endpoints: list[McpEndpointInfo] | None = None
    tool_spec: McpToolSpecification | None = None


class _McpRequest(Request[R], frozen=True):
    """The fields that identify an MCP server in a request of the client."""

    namespace_id: str | None = None
    mcp_name: str | None = None


class QueryMcpServerResponse(Response, frozen=True):
    """The answer to a QueryMcpServerRequest; error code 404 when the server or the version does not exist.

    Attributes:
        mcp_server_detail_info: The MCP server.
    """

    mcp_server_detail_info: McpServerDetailInfo | None = None


class QueryMcpServerRequest(_McpRequest[QueryMcpServerResponse], frozen=True):
    """Reads an MCP server.

    Attributes:
        version: The version to read, or None for the latest.
    """

    version: str | None = None


class ReleaseMcpServerResponse(Response, frozen=True):
    """The answer to a ReleaseMcpServerRequest; error code 409 when the version exists.

    Attributes:
        mcp_id: The id that the server gave the MCP server.
    """

    mcp_id: str | None = None


class ReleaseMcpServerRequest(_McpRequest[ReleaseMcpServerResponse], frozen=True):
    """Publishes a new version of an MCP server.

    Attributes:
        server_specification: The definition.
        tool_specification: The tools.
    """

    server_specification: McpServerBasicInfo | None = None
    tool_specification: McpToolSpecification | None = None


class McpServerEndpointResponse(Response, frozen=True):
    """The answer to an McpServerEndpointRequest.

    Attributes:
        type: The `type` of the request.
    """

    type: str | None = None


class McpServerEndpointRequest(_McpRequest[McpServerEndpointResponse], frozen=True):
    """Registers the address of a process of an MCP server on the connection, or deregisters it.

    Attributes:
        address: The IP address.
        port: The port.
        version: The version that the process serves.
        type: `registerEndpoint` or `deregisterEndpoint`.
    """

    address: str | None = None
    port: int = 0
    version: str | None = None
    type: str | None = None
