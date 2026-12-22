"""FakeMcpServer: the MCP registry of a Nacos server, answering the requests of a FakeRpc."""

from asyncnacos.exceptions import NacosError, ServerError
from asyncnacos.protocol.messages.mcp import (
    McpEndpointInfo,
    McpServerBasicInfo,
    McpServerDetailInfo,
    McpServerEndpointRequest,
    McpServerEndpointResponse,
    McpToolSpecification,
    QueryMcpServerRequest,
    QueryMcpServerResponse,
    ReleaseMcpServerRequest,
    ReleaseMcpServerResponse,
    ServerVersionDetail,
)

from .fake_rpc import FakeRpc

__all__ = ["ABILITIES", "FakeMcpServer"]

ABILITIES = {"mcp": True}
"""The abilities of a server that has the MCP registry."""

Key = tuple[str, str]
"""One version of an MCP server as `(name, version)`."""


class FakeMcpServer:
    """What a Nacos 3.3 server holds of MCP servers, and of their endpoints for each session of a FakeRpc.

    A release creates a version, or fails with code 409 when it exists; the first version of a name is its
    latest, and a later one only with `is_latest`. A query answers with one version, the latest when it names
    none, and with the endpoints that the current session registered, or fails with code 404. A session holds
    one endpoint of each version: a register request replaces it, a deregister request removes it whatever it
    names, and both fail with code 404 for a version that does not exist. Each request first fails with the next
    error of `failures`, if any.

    Attributes:
        released: The definition and the tools of each version, in the order they were released.
        latest: The latest version of each name.
        endpoints: The `(ip, port)` that each session holds of each version.
        failures: The errors that the next requests fail with, in order.
    """

    def __init__(self, rpc: FakeRpc) -> None:
        self.released: dict[Key, tuple[McpServerBasicInfo, McpToolSpecification]] = {}
        self.latest: dict[str, str] = {}
        self.endpoints: dict[str, dict[Key, tuple[str, int]]] = {}
        self.failures: list[NacosError] = []
        self._rpc = rpc
        rpc.answer(ReleaseMcpServerRequest, self._release)
        rpc.answer(QueryMcpServerRequest, self._query)
        rpc.answer(McpServerEndpointRequest, self._endpoint)

    def release(self, name: str, version: str, *, latest: bool = False, description: str = "") -> None:
        """Create a version as a client of the registry would."""
        spec = McpServerBasicInfo(
            name=name,
            protocol="mcp-streamable",
            front_protocol="mcp-streamable",
            description=description,
            version_detail=ServerVersionDetail(version=version, is_latest=latest),
        )
        answer = self._release(ReleaseMcpServerRequest(mcp_name=name, server_specification=spec))
        assert not isinstance(answer, NacosError), answer

    def holding(self, session: str) -> dict[Key, tuple[str, int]]:
        """Return the endpoints that a session holds."""
        return dict(self.endpoints.get(session, {}))

    def _release(self, request: ReleaseMcpServerRequest) -> ReleaseMcpServerResponse | NacosError:
        if self.failures:
            return self.failures.pop(0)
        spec = request.server_specification or McpServerBasicInfo()
        detail = spec.version_detail or ServerVersionDetail()
        name, version = spec.name or "", detail.version or ""
        if (name, version) in self.released:
            return ServerError(f"Mcp Server {name} and target version {version} already exist", code=409)
        if detail.is_latest or name not in self.latest:
            self.latest[name] = version
        self.released[name, version] = (spec, request.tool_specification or McpToolSpecification())
        return ReleaseMcpServerResponse(mcp_id=f"id-{name}")

    def _query(self, request: QueryMcpServerRequest) -> QueryMcpServerResponse | NacosError:
        if self.failures:
            return self.failures.pop(0)
        name = request.mcp_name or ""
        key = (name, request.version or self.latest.get(name, ""))
        if key not in self.released:
            return _not_found(name)
        spec, tools = self.released[key]
        session = self._rpc.session
        held = self.endpoints.get(session.id, {}).get(key) if session is not None else None
        path = spec.remote_server_config.export_path if spec.remote_server_config else None
        detail = McpServerDetailInfo(
            name=spec.name,
            protocol=spec.protocol,
            front_protocol=spec.front_protocol,
            description=spec.description,
            version_detail=ServerVersionDetail(version=key[1], is_latest=self.latest[name] == key[1]),
            remote_server_config=spec.remote_server_config,
            backend_endpoints=[McpEndpointInfo(address=held[0], port=held[1], path=path)] if held else [],
            frontend_endpoints=[],
            tool_spec=tools,
        )
        return QueryMcpServerResponse(mcp_server_detail_info=detail)

    def _endpoint(self, request: McpServerEndpointRequest) -> McpServerEndpointResponse | NacosError:
        # The fake records a request, then answers it before awaiting anything, so the last one is this one.
        held = self.endpoints.setdefault(self._rpc.sent[-1].session, {})
        if self.failures:
            return self.failures.pop(0)
        key = (request.mcp_name or "", request.version or "")
        if key not in self.released:
            return _not_found(key[0])
        if request.type == "deregisterEndpoint":
            held.pop(key, None)
        else:
            held[key] = (request.address or "", request.port)
        return McpServerEndpointResponse(type=request.type)


def _not_found(name: str) -> ServerError:
    return ServerError(f"MCP server `{name}` not found in namespaceId: `public`", code=404)
