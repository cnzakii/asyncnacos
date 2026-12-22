import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import anyio
import pytest
from support.fake_mcp import ABILITIES, FakeMcpServer
from support.fake_rpc import FakeRpc, Sent
from support.helpers import FAST, unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.ai.mcp.models import ServerKey
from asyncnacos.ai.mcp.registrations import Registrations
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import (
    AuthError,
    NacosError,
    ServerError,
    UnansweredError,
    UnavailableError,
    UnsupportedError,
)
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages import mcp as wire

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_V1 = ServerKey(name="calc", version="1.0.0")
_V2 = ServerKey(name="calc", version="2.0.0")
_HELD = ("calc", "1.0.0")


@asynccontextmanager
async def _registrations(fake: FakeRpc) -> AsyncGenerator[Registrations]:
    with anyio.fail_after(600):
        async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
            registrations = Registrations(rpc, namespace="public", backoff=FAST, timeout=1.0)
            task_group.start_soon(each_session, rpc, registrations.serve)
            await wait_all_tasks_blocked()
            yield registrations
            task_group.cancel_scope.cancel()


def _served() -> tuple[FakeRpc, FakeMcpServer]:
    fake = FakeRpc()
    server = FakeMcpServer(fake)
    server.release("calc", "1.0.0")
    server.release("calc", "2.0.0")
    fake.connect(abilities=ABILITIES)
    return fake, server


def _request(type: str, *, ip: str = "10.0.0.1", port: int = 8000) -> wire.McpServerEndpointRequest:
    return wire.McpServerEndpointRequest(
        namespace_id="public", mcp_name="calc", address=ip, port=port, version="1.0.0", type=type
    )


async def test_an_address_is_registered_while_its_block_runs_and_deregistered_when_it_leaves() -> None:
    fake, server = _served()

    async with _registrations(fake) as registrations:
        async with registrations.register(_V1, "10.0.0.1", 8000):
            during = server.holding("session-1")
        after = server.holding("session-1")

    assert (during, after) == ({_HELD: ("10.0.0.1", 8000)}, {})
    assert fake.sent == [
        Sent(
            message=_request(type),
            resource=Resource(module="ai", namespace="public", group="DEFAULT_GROUP", name="calc"),
            session="session-1",
        )
        for type in ("registerEndpoint", "deregisterEndpoint")
    ]


async def test_a_second_block_of_a_name_and_version_raises_and_the_first_keeps_its_address() -> None:
    fake, server = _served()

    async with _registrations(fake) as registrations, registrations.register(_V1, "10.0.0.1", 8000):
        with pytest.raises(RuntimeError, match=r"Version 1\.0\.0 of MCP server calc has an open register block"):
            async with registrations.register(_V1, "10.0.0.2", 8000):
                raise AssertionError
        async with registrations.register(_V2, "10.0.0.2", 8000):
            during = server.holding("session-1")
        after = server.holding("session-1")

    assert during == {_HELD: ("10.0.0.1", 8000), ("calc", "2.0.0"): ("10.0.0.2", 8000)}
    assert after == {_HELD: ("10.0.0.1", 8000)}


async def test_a_block_that_left_makes_room_for_the_next_of_its_name_and_version() -> None:
    fake, server = _served()

    async with _registrations(fake) as registrations:
        async with registrations.register(_V1, "10.0.0.1", 8000):
            pass
        async with registrations.register(_V1, "10.0.0.2", 8001):
            during = server.holding("session-1")

    assert during == {_HELD: ("10.0.0.2", 8001)}


async def test_each_new_session_is_sent_the_address_again() -> None:
    fake, server = _served()

    async with _registrations(fake) as registrations, registrations.register(_V1, "10.0.0.1", 8000):
        fake.connect(abilities=ABILITIES)
        await fake.requested(wire.McpServerEndpointRequest, 2)
        held = server.holding("session-2")

    assert held == {_HELD: ("10.0.0.1", 8000)}
    assert [request.type for request in fake.sent_of(wire.McpServerEndpointRequest)] == [
        "registerEndpoint",
        "registerEndpoint",
        "deregisterEndpoint",
    ]
    assert [item.session for item in fake.sent] == ["session-1", "session-2", "session-2"]


async def test_a_block_left_by_an_exception_deregisters_in_the_background() -> None:
    fake, server = _served()

    async with _registrations(fake) as registrations:
        with pytest.raises(LookupError, match="mine"):
            async with registrations.register(_V1, "10.0.0.1", 8000):
                raise LookupError("mine")
        left = server.holding("session-1")
        await wait_all_tasks_blocked()

    assert (left, server.holding("session-1")) == ({_HELD: ("10.0.0.1", 8000)}, {})


async def test_a_block_cancelled_while_it_is_entered_deregisters_in_the_background() -> None:
    fake, server = _served()

    async with _registrations(fake) as registrations:
        with anyio.CancelScope() as scope:
            scope.cancel()
            async with registrations.register(_V1, "10.0.0.1", 8000):
                raise AssertionError
        await wait_all_tasks_blocked()

    assert server.holding("session-1") == {}
    assert [request.type for request in fake.sent_of(wire.McpServerEndpointRequest)] == [
        "registerEndpoint",
        "deregisterEndpoint",
    ]


@pytest.mark.parametrize(
    "error", [ServerError("boom", code=500), AuthError("no right", code=403)], ids=["server", "auth"]
)
async def test_a_registration_that_the_server_refuses_raises_on_entering_and_is_taken_back(error: NacosError) -> None:
    fake, server = _served()
    server.failures.append(error)

    async with _registrations(fake) as registrations:
        with pytest.raises(type(error)) as caught:
            async with registrations.register(_V1, "10.0.0.1", 8000):
                raise AssertionError
        await wait_all_tasks_blocked()

    assert caught.value is error
    # The server may have registered what it refused, so the address is deregistered.
    assert [request.type for request in fake.sent_of(wire.McpServerEndpointRequest)] == [
        "registerEndpoint",
        "deregisterEndpoint",
    ]


async def test_a_version_that_is_not_published_is_refused_and_its_deregistration_is_done_without_a_retry(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake, _ = _served()
    missing = ServerKey(name="calc", version="9.9.9")

    with caplog.at_level(logging.WARNING):
        async with _registrations(fake) as registrations:
            with pytest.raises(ServerError, match="not found") as caught:
                async with registrations.register(missing, "10.0.0.1", 8000):
                    raise AssertionError
            await anyio.sleep(60)

    assert caught.value.code == 404
    # The server answers the deregistration with not found as well: it has no address to remove.
    assert [request.type for request in fake.sent_of(wire.McpServerEndpointRequest)] == [
        "registerEndpoint",
        "deregisterEndpoint",
    ]
    assert caplog.records == []


async def test_a_deregistration_that_the_server_refuses_otherwise_is_retried_in_the_background(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake, server = _served()

    with caplog.at_level(logging.WARNING):
        async with _registrations(fake) as registrations:
            async with registrations.register(_V1, "10.0.0.1", 8000):
                server.failures.append(ServerError("boom", code=500))
            left = server.holding("session-1")
            await anyio.sleep(1)

    assert (left, server.holding("session-1")) == ({_HELD: ("10.0.0.1", 8000)}, {})
    assert [record.getMessage() for record in caplog.records] == [
        "Could not deregister the endpoint of version 1.0.0 of MCP server calc; retrying in the background: boom"
    ]


async def test_without_an_answer_entering_raises_unanswered_after_the_timeout_and_the_address_is_taken_back() -> None:
    fake, _ = _served()
    never = anyio.Event()

    async def silent(request: wire.McpServerEndpointRequest) -> wire.McpServerEndpointResponse:
        await never.wait()
        raise AssertionError

    fake.answer(wire.McpServerEndpointRequest, silent)

    async with _registrations(fake) as registrations:
        started = anyio.current_time()
        with pytest.raises(UnansweredError, match="register the endpoint"):
            async with registrations.register(_V1, "10.0.0.1", 8000):
                raise AssertionError
        waited = anyio.current_time() - started
        FakeMcpServer(fake).release("calc", "1.0.0")
        await fake.requested(wire.McpServerEndpointRequest, 2, timeout=60)

    assert (waited, fake.sent_of(wire.McpServerEndpointRequest)[1].type) == (1.0, "deregisterEndpoint")


async def test_without_a_session_entering_raises_unavailable_and_nothing_is_sent_later() -> None:
    fake = FakeRpc()
    FakeMcpServer(fake).release("calc", "1.0.0")

    async with _registrations(fake) as registrations:
        with pytest.raises(UnavailableError) as caught:
            async with registrations.register(_V1, "10.0.0.1", 8000):
                raise AssertionError
        fake.connect(abilities=ABILITIES)
        await wait_all_tasks_blocked()

    assert (type(caught.value), fake.sent) == (UnavailableError, [])


async def test_a_server_without_the_registry_refuses_a_registration_and_is_sent_nothing() -> None:
    fake = FakeRpc()
    FakeMcpServer(fake).release("calc", "1.0.0")
    fake.connect(abilities={"lock": True})

    async with _registrations(fake) as registrations:
        with pytest.raises(UnsupportedError, match="Nacos 3"):
            async with registrations.register(_V1, "10.0.0.1", 8000):
                raise AssertionError
        await anyio.sleep(60)

    assert fake.sent == []
