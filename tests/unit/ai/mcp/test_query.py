from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import partial

import anyio
import pytest
from support.fake_mcp import ABILITIES, FakeMcpServer
from support.fake_rpc import FakeRpc, Sent
from support.helpers import FAST, unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.ai import McpEndpoint, McpServerInfo
from asyncnacos.ai.mcp.models import ServerKey
from asyncnacos.ai.mcp.query import query, query_on, server_info
from asyncnacos.core.polled import Polled
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import AuthError, NacosError, ServerError, UnavailableError, UnsupportedError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages import mcp as wire

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_LATEST = ServerKey(name="calc")
_V1 = ServerKey(name="calc", version="1.0.0")
_TOOL = {"name": "add", "inputSchema": {"type": "object"}}


@asynccontextmanager
async def _subscriptions(fake: FakeRpc) -> AsyncGenerator[Polled[ServerKey, McpServerInfo]]:
    with anyio.fail_after(600):
        async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
            subscriptions = Polled(partial(query_on, rpc, "public"), action="read", backoff=FAST, timeout=1.0)
            task_group.start_soon(each_session, rpc, subscriptions.serve)
            await wait_all_tasks_blocked()
            yield subscriptions
            subscriptions.close()
            task_group.cancel_scope.cancel()


def _served() -> tuple[FakeRpc, FakeMcpServer]:
    fake = FakeRpc()
    server = FakeMcpServer(fake)
    fake.connect(abilities=ABILITIES)
    return fake, server


def _endpoints(*endpoints: wire.McpEndpointInfo, front: bool = False) -> wire.McpServerDetailInfo:
    return wire.McpServerDetailInfo(
        version_detail=wire.ServerVersionDetail(version="1.0.0"),
        backend_endpoints=[] if front else list(endpoints),
        frontend_endpoints=list(endpoints) if front else [],
    )


def test_server_info_names_the_version_the_transport_and_the_tools_that_are_switched_off() -> None:
    detail = wire.McpServerDetailInfo(
        name="calc",
        protocol="mcp-sse",
        front_protocol="mcp-streamable",
        description="adds",
        version_detail=wire.ServerVersionDetail(version="2.0.0", is_latest=True),
        tool_spec=wire.McpToolSpecification(
            tools=[_TOOL, {"name": "sub"}],
            tools_meta={"add": wire.McpToolMeta(enabled=True), "sub": wire.McpToolMeta(enabled=False)},
        ),
    )

    assert server_info(_LATEST, detail) == McpServerInfo(
        name="calc",
        version="2.0.0",
        description="adds",
        transport="streamable-http",
        tools=(_TOOL, {"name": "sub"}),
        disabled_tools=frozenset({"sub"}),
    )


def test_server_info_of_a_server_that_is_switched_off_says_so_and_keeps_its_endpoints() -> None:
    detail = wire.McpServerDetailInfo(
        enabled=False, backend_endpoints=[wire.McpEndpointInfo(address="10.0.0.1", port=8000, path="/mcp")]
    )

    info = server_info(_V1, detail)

    assert (info.enabled, [each.url for each in info.endpoints]) == (False, ["http://10.0.0.1:8000/mcp"])


def test_server_info_of_an_answer_without_a_name_or_a_version_takes_them_from_the_key() -> None:
    assert server_info(_V1, wire.McpServerDetailInfo()) == McpServerInfo(name="calc", version="1.0.0")
    assert server_info(_LATEST, wire.McpServerDetailInfo()) == McpServerInfo(name="calc", version="")


@pytest.mark.parametrize(
    ("front_protocol", "protocol", "transport"),
    [
        pytest.param("mcp-streamable", "mcp-sse", "streamable-http", id="front-protocol"),
        pytest.param("", "mcp-sse", "sse", id="blank-front-protocol"),
        pytest.param(None, "mcp-streamable", "streamable-http", id="no-front-protocol"),
        pytest.param(None, "stdio", "stdio", id="another-as-it-is"),
        pytest.param(None, None, "", id="none"),
    ],
)
def test_the_transport_is_what_clients_connect_with_in_the_words_of_mcp(
    front_protocol: str | None, protocol: str | None, transport: str
) -> None:
    detail = wire.McpServerDetailInfo(front_protocol=front_protocol, protocol=protocol)

    assert server_info(_V1, detail).transport == transport


@pytest.mark.parametrize(
    ("protocol", "port", "scheme"),
    [
        pytest.param("https", 8000, "https", id="https"),
        pytest.param("http", 443, "http", id="http"),
        pytest.param(None, 443, "https", id="port-443"),
        pytest.param("", 8443, "https", id="port-8443"),
        pytest.param(None, 8000, "http", id="another-port"),
        pytest.param("mcp-sse", 80, "http", id="another-protocol"),
    ],
)
def test_the_scheme_of_an_endpoint_is_its_protocol_or_follows_its_port(
    protocol: str | None, port: int, scheme: str
) -> None:
    detail = _endpoints(wire.McpEndpointInfo(protocol=protocol, address="10.0.0.1", port=port, path="/mcp"))

    assert server_info(_V1, detail).endpoints == (McpEndpoint(scheme=scheme, host="10.0.0.1", port=port, path="/mcp"),)


def test_the_endpoints_are_the_frontend_ones_if_there_are_any_else_the_backend_ones_sorted_by_address() -> None:
    backend = [wire.McpEndpointInfo(address=f"10.0.0.{last}", port=8000, path="/mcp") for last in (2, 1)]
    front = wire.McpEndpointInfo(protocol="https", address="gw", port=443, path="/calc", headers=[{"name": "k"}])
    both = wire.McpServerDetailInfo(backend_endpoints=backend, frontend_endpoints=[front])

    assert [each.url for each in server_info(_V1, _endpoints(*backend)).endpoints] == [
        "http://10.0.0.1:8000/mcp",
        "http://10.0.0.2:8000/mcp",
    ]
    assert server_info(_V1, both).endpoints == (
        McpEndpoint(scheme="https", host="gw", port=443, path="/calc", headers=({"name": "k"},)),
    )


async def test_query_reads_one_version_or_the_latest_and_returns_none_for_what_does_not_exist() -> None:
    fake, server = _served()
    server.release("calc", "1.0.0")
    server.release("calc", "2.0.0")

    async with fake.open(unanswered) as rpc:
        latest = await query(rpc, "public", _LATEST)
        second = await query(rpc, "public", ServerKey(name="calc", version="2.0.0"))
        missing = (
            await query(rpc, "public", ServerKey(name="calc", version="9")),
            await query(rpc, "ns", ServerKey(name="none")),
        )

    assert (latest and latest.version, second and second.version, missing) == ("1.0.0", "2.0.0", (None, None))
    assert fake.sent[0] == Sent(
        message=wire.QueryMcpServerRequest(namespace_id="public", mcp_name="calc"),
        resource=Resource(module="ai", namespace="public", group="DEFAULT_GROUP", name="calc"),
        session="session-1",
    )
    assert fake.sent[1].message == wire.QueryMcpServerRequest(namespace_id="public", mcp_name="calc", version="2.0.0")


@pytest.mark.parametrize(
    "error", [ServerError("boom", code=500), AuthError("no right", code=403)], ids=["server", "auth"]
)
async def test_query_raises_what_the_server_refuses_it_with(error: NacosError) -> None:
    fake, server = _served()
    server.failures.append(error)

    async with fake.open(unanswered) as rpc:
        with pytest.raises(type(error)) as caught:
            await query(rpc, "public", _LATEST)

    assert caught.value is error


async def test_query_on_a_session_reads_on_that_one_alone() -> None:
    fake, _ = _served()
    ended = fake.session
    assert ended is not None
    fake.connect(abilities=ABILITIES)

    async with fake.open(unanswered) as rpc:
        with pytest.raises(UnavailableError, match="session-1 ended"):
            await query_on(rpc, "public", _V1, ended)

    assert fake.sent == []


async def test_a_subscription_yields_the_current_value_then_each_value_that_differs_read_every_ten_seconds() -> None:
    fake, server = _served()
    server.release("calc", "1.0.0")
    times: list[float] = []

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_LATEST) as infos:
        started = anyio.current_time()
        first = await anext(infos)
        times.append(anyio.current_time() - started)
        server.release("calc", "2.0.0", latest=True, description="new")
        second = await anext(infos)
        times.append(anyio.current_time() - started)

    assert (first, second) == (
        McpServerInfo(name="calc", version="1.0.0", transport="streamable-http"),
        McpServerInfo(name="calc", version="2.0.0", description="new", transport="streamable-http"),
    )
    assert times == [0.0, 10.0]
    assert [item.session for item in fake.sent] == ["session-1", "session-1"]


async def test_a_subscription_yields_none_while_the_server_does_not_exist() -> None:
    fake, server = _served()

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_V1) as infos:
        first = await anext(infos)
        server.release("calc", "1.0.0")
        second = await anext(infos)
        del server.released["calc", "1.0.0"]
        third = await anext(infos)

    assert (first, second and second.version, third) == (None, "1.0.0", None)


async def test_a_value_that_differs_only_in_the_order_of_its_endpoints_is_not_yielded() -> None:
    fake = FakeRpc()
    fake.connect(abilities=ABILITIES)
    a, b = (wire.McpEndpointInfo(address=f"10.0.0.{last}", port=8000) for last in (1, 2))
    orders = [[a, b], [b, a], [b, a], [a]]
    fake.answer(
        wire.QueryMcpServerRequest,
        lambda request: wire.QueryMcpServerResponse(mcp_server_detail_info=_endpoints(*orders.pop(0))),
    )

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_V1) as infos:
        started = anyio.current_time()
        seen = [[each.host for each in info.endpoints] for info in (await anext(infos), await anext(infos)) if info]
        waited = anyio.current_time() - started

    # The second and the third read gave the endpoints of the first in another order.
    assert (seen, waited) == ([["10.0.0.1", "10.0.0.2"], ["10.0.0.1"]], 30.0)


async def test_subscriptions_of_one_server_share_their_reads_and_ending_them_sends_nothing() -> None:
    fake, server = _served()
    server.release("calc", "1.0.0")

    async with _subscriptions(fake) as subscriptions:
        async with subscriptions.subscribe(_V1) as first, subscriptions.subscribe(_V1) as second:
            values = (await anext(first), await anext(second))
            async with subscriptions.subscribe(_LATEST) as latest:
                await anext(latest)
            during = [request.version for request in fake.sent_of(wire.QueryMcpServerRequest)]
        await anyio.sleep(25)

    assert values[0] is values[1]
    assert (during, len(fake.sent)) == (["1.0.0", None], 2)


async def test_a_new_session_reads_the_followed_servers_at_once() -> None:
    fake, server = _served()
    server.release("calc", "1.0.0")

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_V1) as infos:
        await anext(infos)
        started = anyio.current_time()
        del server.released["calc", "1.0.0"]
        server.release("calc", "1.0.0", description="new")
        fake.connect(abilities=ABILITIES)
        second = await anext(infos)
        waited = anyio.current_time() - started

    assert (second and second.description, waited) == ("new", 0.0)
    assert [item.session for item in fake.sent] == ["session-1", "session-2"]


async def test_a_read_that_fails_is_retried_and_the_subscription_keeps_its_value_meanwhile() -> None:
    fake, server = _served()
    server.release("calc", "1.0.0")
    times: list[float] = []

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_LATEST) as infos:
        started = anyio.current_time()
        await anext(infos)
        server.failures.append(UnavailableError("down"))
        await fake.requested(wire.QueryMcpServerRequest, 3, timeout=60)
        times.append(round(anyio.current_time() - started, 2))
        server.release("calc", "2.0.0", latest=True)
        second = await anext(infos)
        times.append(round(anyio.current_time() - started, 2))

    # The read at ten seconds failed and was retried after the backoff; the next read came ten seconds after it.
    assert (second and second.version, times) == ("2.0.0", [10.01, 20.01])


@pytest.mark.parametrize(
    "error", [ServerError("boom", code=500), AuthError("no right", code=403)], ids=["server", "auth"]
)
async def test_a_subscription_whose_first_read_the_server_refuses_raises_on_entering_and_the_next_starts_afresh(
    error: NacosError,
) -> None:
    fake, server = _served()
    server.release("calc", "1.0.0")
    server.failures.append(error)

    async with _subscriptions(fake) as subscriptions:
        with pytest.raises(type(error)) as caught:
            async with subscriptions.subscribe(_V1):
                raise AssertionError
        async with subscriptions.subscribe(_V1) as infos:
            first = await anext(infos)

    assert (caught.value, first and first.version) == (error, "1.0.0")


async def test_without_a_server_entering_a_subscription_raises_unavailable_after_the_timeout() -> None:
    fake = FakeRpc()

    async with _subscriptions(fake) as subscriptions:
        started = anyio.current_time()
        with pytest.raises(UnavailableError, match=r"No server answered within 1\.0 s"):
            async with subscriptions.subscribe(_V1):
                raise AssertionError
        waited = anyio.current_time() - started

    assert waited == 1.0


async def test_a_server_without_the_registry_refuses_a_subscription_on_entering_and_nothing_is_sent() -> None:
    fake = FakeRpc()
    FakeMcpServer(fake)
    fake.connect(abilities={"lock": True})

    async with _subscriptions(fake) as subscriptions:
        with pytest.raises(UnsupportedError, match="Nacos 3"):
            async with subscriptions.subscribe(_V1):
                raise AssertionError
        await anyio.sleep(25)

    assert fake.sent == []


async def test_reconnecting_to_a_server_without_the_registry_ends_the_iteration_with_unsupported() -> None:
    fake, server = _served()
    server.release("calc", "1.0.0")

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_V1) as infos:
        await anext(infos)
        fake.connect(abilities={})
        with pytest.raises(UnsupportedError, match="Nacos 3"):
            await anext(infos)
        await anyio.sleep(25)

    assert [item.session for item in fake.sent] == ["session-1"]


async def test_close_ends_the_iteration_of_every_subscription() -> None:
    fake, server = _served()
    server.release("calc", "1.0.0")

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_V1) as infos:
        subscriptions.close()
        rest = [info async for info in infos]

    assert [info and info.version for info in rest] == ["1.0.0"]
