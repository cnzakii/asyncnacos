from collections.abc import Mapping
from typing import Any

import anyio
import pytest
from support.fake_nacos import PORT_OFFSET, FakeNacos
from support.tasks import library_tasks

from asyncnacos.ai import McpEndpoint, McpRegistryClient, McpServerInfo
from asyncnacos.exceptions import ConflictError, ServerError, UnansweredError, UnsupportedError
from asyncnacos.protocol import Response
from asyncnacos.protocol.messages import mcp as wire
from asyncnacos.protocol.messages.config import ConfigChangeNotifyRequest

pytestmark = pytest.mark.anyio

_TOOL = {"name": "add", "description": "adds", "inputSchema": {"type": "object"}}


def _client(nacos: FakeNacos, **options: Any) -> McpRegistryClient:
    return McpRegistryClient(servers=[str(nacos.address)], grpc_port_offset=PORT_OFFSET, timeout=2.0, **options)


def _found(request: wire.QueryMcpServerRequest, headers: Mapping[str, str]) -> Response:
    detail = wire.McpServerDetailInfo(
        name=request.mcp_name,
        protocol="mcp-streamable",
        front_protocol="mcp-streamable",
        description="adds",
        version_detail=wire.ServerVersionDetail(version=request.version or "2.0.0"),
        backend_endpoints=[wire.McpEndpointInfo(address="10.0.0.1", port=8000, path="/mcp")],
        tool_spec=wire.McpToolSpecification(tools=[_TOOL], tools_meta={"add": wire.McpToolMeta(enabled=False)}),
    )
    return wire.QueryMcpServerResponse(mcp_server_detail_info=detail)


def _missing(request: wire.QueryMcpServerRequest, headers: Mapping[str, str]) -> Response:
    return wire.QueryMcpServerResponse(result_code=500, error_code=404, message="MCP server `calc` not found")


def _mcp(nacos: FakeNacos) -> list[Any]:
    return [item.message for item in nacos.received if type(item.message).__module__ == wire.__name__]


@pytest.mark.parametrize(
    ("arguments", "match"),
    [
        pytest.param({"timeout": -1}, r"\$\.timeout", id="timeout"),
        pytest.param({"namespace": "a b"}, r"\$\.namespace", id="namespace"),
        pytest.param({"storage": None}, "unknown field `storage`", id="storage"),
    ],
)
def test_the_constructor_validates_its_arguments(arguments: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        McpRegistryClient(servers=["127.0.0.1"], **arguments)


async def test_the_entry_points_validate_their_arguments_before_sending(nacos: FakeNacos) -> None:
    stdio: Any = "stdio"
    names: Any = ["add"]
    with anyio.fail_after(5):
        async with _client(nacos) as mcp:
            with pytest.raises(ValueError, match=r"\$\.name"):
                await mcp.get("a b")
            with pytest.raises(ValueError, match=r"\$\.version"):
                await mcp.get("calc", version=" ")
            with pytest.raises(ValueError, match=r"\$\.version"):
                await mcp.publish("calc", version="")
            # The server would take it and never find it again.
            with pytest.raises(ValueError, match=r"\$\.version"):
                await mcp.publish("calc", version="1.0.0+build.5")
            with pytest.raises(ValueError, match=r"\$\.transport"):
                await mcp.publish("calc", version="1", transport=stdio)
            # What an MCP library dumps without its aliases.
            with pytest.raises(ValueError, match=r"`tools\[1\]` needs a `name` and an `inputSchema`"):
                await mcp.publish("calc", version="1", tools=[_TOOL, {"name": "sub", "input_schema": {}}])
            with pytest.raises(ValueError, match=r"`tools\[0\]` needs a `name`"):
                await mcp.publish("calc", version="1", tools=[{"inputSchema": {}}])
            with pytest.raises(ValueError, match=r"`tools\[0\]` needs a `name`"):
                await mcp.publish("calc", version="1", tools=names)
            with pytest.raises(ValueError, match=r"Expected an IPv4 or IPv6 address, got 'example\.com' - at `\$\.ip`"):
                mcp.register("calc", "example.com", 8000, version="1")
            with pytest.raises(ValueError, match=r"\$\.port"):
                mcp.register("calc", "10.0.0.1", 0, version="1")
            with pytest.raises(ValueError, match=r"\$\.version"):
                mcp.register("calc", "10.0.0.1", 8000, version="")
            with pytest.raises(ValueError, match=r"\$\.name"):
                mcp.subscribe("")

    assert _mcp(nacos) == []


async def test_the_client_labels_its_connection_and_get_returns_the_server_or_none(nacos: FakeNacos) -> None:
    nacos.handle(wire.QueryMcpServerRequest, _found)

    with anyio.fail_after(5):
        async with _client(nacos, namespace="ns") as mcp:
            latest = await mcp.get("calc")
            first = await mcp.get("calc", version="1.0.0")
            nacos.handle(wire.QueryMcpServerRequest, _missing)
            missing = await mcp.get("calc")
            connection = await nacos.connected()

    assert latest == McpServerInfo(
        name="calc",
        version="2.0.0",
        description="adds",
        transport="streamable-http",
        tools=(_TOOL,),
        disabled_tools=frozenset({"add"}),
        endpoints=(McpEndpoint(scheme="http", host="10.0.0.1", port=8000, path="/mcp"),),
    )
    assert (first and first.version, missing) == ("1.0.0", None)
    assert (connection.setup.labels or {}).get("module") == "ai"
    assert [(request.namespace_id, request.mcp_name, request.version) for request in _mcp(nacos)] == [
        ("ns", "calc", None),
        ("ns", "calc", "1.0.0"),
        ("ns", "calc", None),
    ]


async def test_get_raises_a_failure_that_is_not_the_absence_of_the_server(nacos: FakeNacos) -> None:
    nacos.handle(
        wire.QueryMcpServerRequest,
        lambda request, headers: wire.QueryMcpServerResponse(result_code=500, error_code=500, message="boom"),
    )

    with anyio.fail_after(5):
        async with _client(nacos) as mcp:
            with pytest.raises(ServerError, match="boom"):
                await mcp.get("calc")


async def test_publish_sends_the_definition_and_the_tools_as_they_are(nacos: FakeNacos) -> None:
    nacos.handle(wire.ReleaseMcpServerRequest, lambda request, headers: wire.ReleaseMcpServerResponse(mcp_id="id"))
    tool = {**_TOOL, "title": "Add", "annotations": {"readOnlyHint": True}}

    with anyio.fail_after(5):
        async with _client(nacos) as mcp:
            await mcp.publish("calc", version="1.0.0")
            await mcp.publish(
                "calc", version="2.0.0", description="adds", tools=[tool], path="/sse", transport="sse", latest=True
            )

    first, second = _mcp(nacos)
    assert first == wire.ReleaseMcpServerRequest(
        request_id=first.request_id,
        namespace_id="public",
        mcp_name="calc",
        server_specification=wire.McpServerBasicInfo(
            name="calc",
            protocol="mcp-streamable",
            front_protocol="mcp-streamable",
            description="",
            version_detail=wire.ServerVersionDetail(version="1.0.0", is_latest=False),
            remote_server_config=wire.McpServerRemoteServiceConfig(export_path="/mcp"),
        ),
        tool_specification=wire.McpToolSpecification(tools=[]),
    )
    assert second == wire.ReleaseMcpServerRequest(
        request_id=second.request_id,
        namespace_id="public",
        mcp_name="calc",
        server_specification=wire.McpServerBasicInfo(
            name="calc",
            protocol="mcp-sse",
            front_protocol="mcp-sse",
            description="adds",
            version_detail=wire.ServerVersionDetail(version="2.0.0", is_latest=True),
            remote_server_config=wire.McpServerRemoteServiceConfig(export_path="/sse"),
        ),
        tool_specification=wire.McpToolSpecification(tools=[tool]),
    )


async def test_publish_raises_conflict_for_a_version_that_exists_and_other_refusals_as_they_are(
    nacos: FakeNacos,
) -> None:
    codes = [409, 400]
    nacos.handle(
        wire.ReleaseMcpServerRequest,
        lambda request, headers: wire.ReleaseMcpServerResponse(
            result_code=500, error_code=codes.pop(0), message="refused"
        ),
    )

    with anyio.fail_after(5):
        async with _client(nacos) as mcp:
            with pytest.raises(ConflictError, match="refused") as conflict:
                await mcp.publish("calc", version="1.0.0")
            with pytest.raises(ServerError, match="refused") as other:
                await mcp.publish("calc", version="1.0.0")

    assert (conflict.value.code, type(other.value), other.value.code) == (409, ServerError, 400)


async def test_a_publish_that_lost_its_connection_is_not_sent_again(nacos: FakeNacos) -> None:
    async def drop_and_hang(request: wire.ReleaseMcpServerRequest, headers: Mapping[str, str]) -> Response:
        nacos.connections[0].drop()
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    nacos.handle(wire.ReleaseMcpServerRequest, drop_and_hang)

    with anyio.fail_after(5):
        async with _client(nacos) as mcp:
            with pytest.raises(UnansweredError):
                await mcp.publish("calc", version="1.0.0")
            await nacos.connected(2)

    assert len(_mcp(nacos)) == 1


async def test_register_keeps_an_address_while_its_block_runs_and_one_block_per_version(nacos: FakeNacos) -> None:
    nacos.handle(
        wire.McpServerEndpointRequest, lambda request, headers: wire.McpServerEndpointResponse(type=request.type)
    )

    with anyio.fail_after(5):
        async with (
            _client(nacos, namespace="ns") as mcp,
            mcp.register("calc", "fd00::1", 8000, version="1.0.0"),
        ):
            with pytest.raises(RuntimeError, match="has an open register block already"):
                async with mcp.register("calc", "10.0.0.2", 8000, version="1.0.0"):
                    raise AssertionError
            during = [request.type for request in _mcp(nacos)]

    first, last = _mcp(nacos)
    assert during == ["registerEndpoint"]
    assert first == wire.McpServerEndpointRequest(
        request_id=first.request_id,
        namespace_id="ns",
        mcp_name="calc",
        address="fd00::1",
        port=8000,
        version="1.0.0",
        type="registerEndpoint",
    )
    assert last == wire.McpServerEndpointRequest(
        request_id=last.request_id,
        namespace_id="ns",
        mcp_name="calc",
        address="fd00::1",
        port=8000,
        version="1.0.0",
        type="deregisterEndpoint",
    )


async def test_leaving_the_client_ends_the_subscriptions_and_closes_the_connection(nacos: FakeNacos) -> None:
    nacos.handle(wire.QueryMcpServerRequest, _found)

    with anyio.fail_after(5):
        async with _client(nacos) as mcp, mcp.subscribe("calc") as infos:
            first = await anext(infos)
            connection = await nacos.connected()
            await mcp.__aexit__(None, None, None)
            rest = [info async for info in infos]
        tasks = library_tasks()
        # The server sees the end of the stream a moment after the client closed it.
        await connection.closed.wait()

    assert (first and first.version, rest, tasks) == ("2.0.0", [], [])


async def test_every_method_raises_unsupported_on_a_server_without_the_registry() -> None:
    async with FakeNacos(abilities={"supportPersistentInstanceByGrpc": True}) as nacos:
        with anyio.fail_after(5):
            async with _client(nacos) as mcp:
                with pytest.raises(UnsupportedError, match="Nacos 3"):
                    await mcp.get("calc")
                with pytest.raises(UnsupportedError, match="Nacos 3"):
                    await mcp.publish("calc", version="1.0.0")
                with pytest.raises(UnsupportedError, match="Nacos 3"):
                    async with mcp.register("calc", "10.0.0.1", 8000, version="1.0.0"):
                        raise AssertionError
                with pytest.raises(UnsupportedError, match="Nacos 3"):
                    async with mcp.subscribe("calc"):
                        raise AssertionError
                healthy = await mcp.is_healthy()

    assert (healthy, _mcp(nacos)) == (True, [])


async def test_a_method_outside_the_block_raises_runtime_error(nacos: FakeNacos) -> None:
    mcp = _client(nacos)
    with pytest.raises(RuntimeError, match="inside its async with block"):
        await mcp.get("calc")
    with anyio.fail_after(5):
        async with mcp:
            pass

    with pytest.raises(RuntimeError, match="inside its async with block"):
        mcp.register("calc", "10.0.0.1", 8000, version="1.0.0")
    with pytest.raises(RuntimeError, match="inside its async with block"):
        mcp.subscribe("calc")
    with pytest.raises(RuntimeError, match="inside its async with block"):
        await mcp.publish("calc", version="1.0.0")
    with pytest.raises(RuntimeError, match="inside its async with block"):
        await mcp.is_healthy()


async def test_entering_the_client_while_it_is_open_raises_and_entering_it_after_it_left_reconnects(
    nacos: FakeNacos,
) -> None:
    mcp = _client(nacos)

    with anyio.fail_after(5):
        async with mcp:
            with pytest.raises(RuntimeError, match="McpRegistryClient is already open"):
                async with mcp:
                    raise AssertionError
            healthy = await mcp.is_healthy()
        async with mcp:
            again = await mcp.is_healthy()

    assert (healthy, again, len(nacos.connections)) == (True, True, 2)


async def test_a_cancelled_client_releases_everything_at_once(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        with anyio.CancelScope() as scope:
            async with _client(nacos):
                scope.cancel()
                await anyio.sleep_forever()
        tasks = library_tasks()

    assert tasks == []


async def test_a_push_gets_no_answer(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _client(nacos):
            connection = await nacos.connected()
            with pytest.raises(TimeoutError):
                await connection.push(ConfigChangeNotifyRequest(), timeout=0.2)


def test_repr_names_the_namespace() -> None:
    assert repr(McpRegistryClient(servers=["127.0.0.1"], namespace="dev")) == "McpRegistryClient(namespace='dev')"
