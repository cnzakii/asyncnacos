from collections.abc import Mapping
from typing import Any

from support.fake_nacos import PORT_OFFSET, FakeNacos

from asyncnacos.protocol import Response
from asyncnacos.protocol.messages import mcp as wire
from asyncnacos.protocol.messages.connection import HealthCheckRequest
from asyncnacos.sync import SyncMcpRegistryClient


def _client(nacos: FakeNacos, **options: Any) -> SyncMcpRegistryClient:
    return SyncMcpRegistryClient(servers=[str(nacos.address)], grpc_port_offset=PORT_OFFSET, timeout=2.0, **options)


def _found(request: wire.QueryMcpServerRequest, headers: Mapping[str, str]) -> Response:
    detail = wire.McpServerDetailInfo(
        name=request.mcp_name, version_detail=wire.ServerVersionDetail(version=request.version or "2.0.0")
    )
    return wire.QueryMcpServerResponse(mcp_server_detail_info=detail)


def _sent(nacos: FakeNacos, message_type: type[Any]) -> list[Any]:
    return [item.message for item in nacos.received if isinstance(item.message, message_type)]


def test_get_and_a_subscription_return_what_the_server_holds(nacos: FakeNacos) -> None:
    nacos.handle(wire.QueryMcpServerRequest, _found)

    with _client(nacos, namespace="ns") as client:
        read = client.get("calc", version="1.0.0")
        with client.subscribe("calc") as infos:
            for info in infos:
                first = info
                break

    assert (read and read.version, first and first.version) == ("1.0.0", "2.0.0")
    assert [(request.namespace_id, request.version) for request in _sent(nacos, wire.QueryMcpServerRequest)] == [
        ("ns", "1.0.0"),
        ("ns", None),
    ]


def test_publish_passes_every_argument_on(nacos: FakeNacos) -> None:
    nacos.handle(wire.ReleaseMcpServerRequest, lambda request, headers: wire.ReleaseMcpServerResponse(mcp_id="id"))
    tool = {"name": "add", "inputSchema": {"type": "object"}}

    with _client(nacos) as client:
        client.publish(
            "calc", version="1.0.0", description="adds", tools=[tool], path="/sse", transport="sse", latest=True
        )

    (request,) = _sent(nacos, wire.ReleaseMcpServerRequest)
    assert request.server_specification == wire.McpServerBasicInfo(
        name="calc",
        protocol="mcp-sse",
        front_protocol="mcp-sse",
        description="adds",
        version_detail=wire.ServerVersionDetail(version="1.0.0", is_latest=True),
        remote_server_config=wire.McpServerRemoteServiceConfig(export_path="/sse"),
    )
    assert request.tool_specification == wire.McpToolSpecification(tools=[tool])


def test_register_keeps_the_address_registered_while_the_block_runs(nacos: FakeNacos) -> None:
    nacos.handle(
        wire.McpServerEndpointRequest, lambda request, headers: wire.McpServerEndpointResponse(type=request.type)
    )

    with _client(nacos) as client:
        with client.register("calc", "10.0.0.1", 8000, version="1.0.0"):
            during = [request.type for request in _sent(nacos, wire.McpServerEndpointRequest)]
        after = [
            (request.type, request.address, request.port, request.version)
            for request in _sent(nacos, wire.McpServerEndpointRequest)
        ]

    assert during == ["registerEndpoint"]
    assert after == [
        ("registerEndpoint", "10.0.0.1", 8000, "1.0.0"),
        ("deregisterEndpoint", "10.0.0.1", 8000, "1.0.0"),
    ]


def test_is_healthy_asks_the_server(nacos: FakeNacos) -> None:
    with _client(nacos) as client:
        healthy = client.is_healthy()

    assert (healthy, HealthCheckRequest.__name__ in nacos.received_types()) == (True, True)


def test_repr_names_the_async_client() -> None:
    client = SyncMcpRegistryClient(servers=["127.0.0.1"], namespace="dev")

    assert repr(client) == "SyncMcpRegistryClient(namespace='dev')"
