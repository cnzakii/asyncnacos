from collections import Counter
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

import anyio
import pytest
from support.fake_naming import FakeNamingServer
from support.fake_rpc import FakeRpc, Sent
from support.helpers import FAST, unanswered
from support.tasks import library_tasks, wait_all_tasks_blocked

from asyncnacos.core import reconcile
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import AuthError, NacosError, ServerError, UnavailableError
from asyncnacos.naming.models import Instance, ServiceKey
from asyncnacos.naming.registrations import Registrations
from asyncnacos.protocol import Resource, Response
from asyncnacos.protocol.messages import naming as wire

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_KEY = ServiceKey(service="orders", group="g")
_HELD = ("g", "orders")
A = Instance(ip="10.0.0.1", port=1, metadata={"zone": "a"})
B = Instance(ip="10.0.0.2", port=2)
C = Instance(ip="10.0.0.3", port=3, cluster="blue")


async def _enter_and_leave(registration: AbstractAsyncContextManager[None]) -> None:
    async with registration:
        pass


@asynccontextmanager
async def _registrations(fake: FakeRpc, *, timeout: float = 1.0) -> AsyncGenerator[Registrations]:
    async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
        registrations = Registrations(rpc, namespace="public", backoff=FAST, timeout=timeout)
        task_group.start_soon(each_session, rpc, registrations.serve)
        await wait_all_tasks_blocked()
        yield registrations
        task_group.cancel_scope.cancel()


async def test_one_instance_is_registered_with_an_instance_request() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, registrations.register(_KEY, (A,)):
            during = server.holding("session-1")

    assert during == {_HELD: [("10.0.0.1", 1)]}
    assert fake.sent[0] == Sent(
        message=wire.InstanceRequest(
            namespace="public",
            service_name="orders",
            group_name="g",
            type="registerInstance",
            instance=wire.Instance(ip="10.0.0.1", port=1, cluster_name="DEFAULT", metadata={"zone": "a"}),
        ),
        resource=Resource(module="naming", namespace="public", group="g", name="orders"),
        session="session-1",
    )


async def test_overlapping_blocks_hold_their_union_and_leaving_one_keeps_the_rest() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()
    seen = []

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations:
            async with registrations.register(_KEY, (A,)):
                async with registrations.register(_KEY, (B, C)):
                    seen.append(server.holding("session-1"))
                seen.append(server.holding("session-1"))
            seen.append(server.holding("session-1"))

    assert seen == [
        {_HELD: [("10.0.0.1", 1), ("10.0.0.2", 2), ("10.0.0.3", 3)]},
        {_HELD: [("10.0.0.1", 1)]},
        {},
    ]
    assert [type(message).__name__ for message in (item.message for item in fake.sent)] == [
        "InstanceRequest",
        "BatchInstanceRequest",
        "InstanceRequest",
        "InstanceRequest",
    ]
    assert fake.sent_of(wire.InstanceRequest)[-1].type == "deregisterInstance"


async def test_the_later_block_describes_an_instance_both_blocks_register() -> None:
    fake = FakeRpc()
    FakeNamingServer(fake)
    fake.connect()
    again = Instance(ip=A.ip, port=A.port, metadata={"zone": "b"})

    with anyio.fail_after(5):
        async with (
            _registrations(fake) as registrations,
            registrations.register(_KEY, (A, B)),
            registrations.register(_KEY, (again,)),
        ):
            pass

    batch = fake.sent_of(wire.BatchInstanceRequest)[1]
    assert [(item.ip, item.metadata) for item in batch.instances or ()] == [
        ("10.0.0.1", {"zone": "b"}),
        ("10.0.0.2", {}),
    ]


async def test_leaving_a_block_keeps_the_description_of_the_later_of_the_blocks_still_open() -> None:
    fake = FakeRpc()
    FakeNamingServer(fake)
    fake.connect()
    again = Instance(ip=A.ip, port=A.port, metadata={"zone": "b"})

    with anyio.fail_after(5):
        async with (
            _registrations(fake) as registrations,
            registrations.register(_KEY, (A,)),
            registrations.register(_KEY, (again,)),
        ):
            # A third block registers what the first one does, and leaves.
            async with registrations.register(_KEY, (A,)):
                pass
            held = fake.sent_of(wire.InstanceRequest)[-1].instance

    assert held is not None
    assert held.metadata == {"zone": "b"}


async def test_a_refused_registration_raises_and_restores_what_the_other_blocks_hold() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, registrations.register(_KEY, (A,)):
            fake.answer(wire.BatchInstanceRequest, ServerError("refused", code=500))
            with pytest.raises(ServerError, match="refused"):
                async with registrations.register(_KEY, (B,)):
                    raise AssertionError("entered")
            await fake.requested(wire.InstanceRequest, 2)
            await wait_all_tasks_blocked()
            after = server.holding("session-1")

    assert after == {_HELD: [("10.0.0.1", 1)]}


async def test_a_failed_deregistration_does_not_raise_and_is_retried_in_the_background() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations:
            async with registrations.register(_KEY, (A,)):
                server.failures.append(UnavailableError("down"))
            await fake.requested(wire.InstanceRequest, 3)
            await wait_all_tasks_blocked()
            after = server.holding("session-1")

    assert after == {}


async def test_a_cancelled_block_is_deregistered_in_the_background() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations:
            with anyio.CancelScope() as scope:
                async with registrations.register(_KEY, (A,)):
                    scope.cancel()
                    await anyio.sleep_forever()
            await fake.requested(wire.InstanceRequest, 2)
            await wait_all_tasks_blocked()
            after = server.holding("session-1")

    assert after == {}


async def test_a_new_session_is_sent_the_union_of_every_service() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    other = ServiceKey(service="users", group="g")
    fake.connect()

    with anyio.fail_after(5):
        async with (
            _registrations(fake) as registrations,
            registrations.register(_KEY, (A, B)),
            registrations.register(other, (C,)),
        ):
            fake.connect()
            await fake.requested(wire.InstanceRequest, 2)
            await fake.requested(wire.BatchInstanceRequest, 2)
            await wait_all_tasks_blocked()
            replayed = server.holding("session-2")

    assert replayed == {_HELD: [("10.0.0.1", 1), ("10.0.0.2", 2)], ("g", "users"): [("10.0.0.3", 3)]}


async def test_a_service_the_server_refuses_after_a_reconnection_keeps_no_other_service_off_the_new_session() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    keys = [ServiceKey(service=f"s{index}", group="g") for index in range(6)]
    fake.connect()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, AsyncExitStack() as stack:
            for key in keys:
                await stack.enter_async_context(registrations.register(key, (A,)))
            server.refusing[("g", "s2")] = AuthError("permission denied", code=403)
            fake.connect()
            # Six registrations on each session, then the retries of the refused one.
            await fake.requested(wire.InstanceRequest, 14)
            replayed = server.holding("session-2")
            sent = Counter(request.service_name for request in fake.sent_of(wire.InstanceRequest)[6:])

    assert replayed == {("g", key.service): [("10.0.0.1", 1)] for key in keys if key.service != "s2"}
    assert {service: count for service, count in sent.items() if service != "s2"} == dict.fromkeys(
        ["s0", "s1", "s3", "s4", "s5"], 1
    )


async def test_a_block_that_leaves_while_a_new_session_replays_it_leaves_no_instance() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()
    leave = anyio.Event()

    async def register(registrations: Registrations) -> None:
        async with registrations.register(_KEY, (A,)):
            await leave.wait()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, anyio.create_task_group() as task_group:
            task_group.start_soon(register, registrations)
            await fake.requested(wire.InstanceRequest)
            server.held = anyio.Event()
            fake.connect()
            await fake.requested(wire.InstanceRequest, 2)
            leave.set()
            await wait_all_tasks_blocked()
            server.held.set()
            await fake.requested(wire.InstanceRequest, 3)
            await wait_all_tasks_blocked()
            after = server.holding("session-2")

    assert after == {}


async def test_a_registration_whose_first_session_closed_at_once_is_replayed_on_the_next() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.held = anyio.Event()
    fake.connect()
    entered = anyio.Event()

    async def register(registrations: Registrations) -> None:
        async with registrations.register(_KEY, (A,)):
            entered.set()
            await anyio.sleep_forever()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, anyio.create_task_group() as task_group:
            task_group.start_soon(register, registrations)
            await fake.requested(wire.InstanceRequest)
            fake.drop()
            server.held.set()
            await wait_all_tasks_blocked()
            waiting = entered.is_set()
            fake.connect()
            # The block that was entering when the session closed enters once the next one took its instance.
            await entered.wait()
            replayed = server.holding("session-2")
            task_group.cancel_scope.cancel()

    assert (waiting, replayed) == (False, {_HELD: [("10.0.0.1", 1)]})


async def test_a_slow_registration_does_not_hold_up_another_service() -> None:
    fake = FakeRpc()
    slow = anyio.Event()

    async def instance(request: wire.InstanceRequest) -> Response:
        if request.service_name == "orders":
            await slow.wait()
        return wire.InstanceResponse()

    fake.answer(wire.InstanceRequest, instance)
    fake.connect()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, anyio.create_task_group() as task_group:
            task_group.start_soon(_enter_and_leave, registrations.register(_KEY, (A,)))
            await fake.requested(wire.InstanceRequest)
            async with registrations.register(ServiceKey(service="users", group="g"), (B,)):
                pass
            slow.set()

    assert [request.service_name for request in fake.sent_of(wire.InstanceRequest)][:3] == ["orders", "users", "users"]


async def test_leaving_waits_no_longer_than_the_timeout_and_leaves_no_task() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _registrations(fake, timeout=0.05) as registrations:
            async with registrations.register(_KEY, (A,)):
                server.held = anyio.Event()
                start = anyio.current_time()
            waited = anyio.current_time() - start
        tasks = library_tasks()

    assert waited < 0.5
    assert tasks == []


async def test_a_block_entered_while_the_last_deregistration_is_on_its_way_registers_after_it() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()
    deregistering = anyio.Event()
    proceed = anyio.Event()

    async def held(request: wire.InstanceRequest) -> Response | NacosError:
        if request.type == "deregisterInstance":
            deregistering.set()
            await proceed.wait()
        return await server._instance(request)

    fake.answer(wire.InstanceRequest, held)

    registered = anyio.Event()
    leave = anyio.Event()

    async def hold_b(registrations: Registrations) -> None:
        async with registrations.register(_KEY, (B,)):
            registered.set()
            await leave.wait()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, anyio.create_task_group() as task_group:
            task_group.start_soon(_enter_and_leave, registrations.register(_KEY, (A,)))
            await deregistering.wait()
            task_group.start_soon(hold_b, registrations)
            await wait_all_tasks_blocked()
            proceed.set()
            await registered.wait()
            after = server.holding("session-1")
            leave.set()

    assert after == {_HELD: [("10.0.0.2", 2)]}


async def test_a_registration_that_the_server_applies_after_the_deregistration_is_removed_by_the_resync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(reconcile, "RESYNC", 0.05)
    fake = FakeRpc(timeout=0.05)
    server = FakeNamingServer(fake)
    fake.connect()
    lost: list[wire.InstanceRequest] = []
    ghosts: list[dict[tuple[str, str], list[tuple[str, int]]]] = []

    async def instance(request: wire.InstanceRequest) -> Response | NacosError:
        if request.type == "registerInstance" and not lost:
            # The server takes longer to register than the client waits for it.
            lost.append(request)
            await anyio.sleep_forever()
        response = await server._instance(request)
        if lost and not ghosts:
            # The deregistration that followed the lost request: the server now gets to that request.
            await server._instance(lost[0])
            ghosts.append(server.holding("session-1"))
        return response

    fake.answer(wire.InstanceRequest, instance)

    with anyio.fail_after(5):
        async with _registrations(fake, timeout=0.05) as registrations:
            with pytest.raises(UnavailableError):
                async with registrations.register(_KEY, (A,)):
                    raise AssertionError("entered")
            await fake.requested(wire.InstanceRequest, 3)
            await wait_all_tasks_blocked()
            after = server.holding("session-1")

    assert (ghosts, after) == ([{_HELD: [("10.0.0.1", 1)]}], {})
    assert [request.type for request in fake.sent_of(wire.InstanceRequest)] == [
        "registerInstance",
        "deregisterInstance",
        "deregisterInstance",
    ]


async def test_a_registration_that_no_request_failed_on_is_not_sent_again(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reconcile, "RESYNC", 0.05)
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, registrations.register(_KEY, (A,)):
            server.failures.append(ServerError("refused", code=500))
            with pytest.raises(ServerError, match="refused"):
                async with registrations.register(ServiceKey(service="users", group="g"), (B,)):
                    raise AssertionError("entered")
            # The refused service is deregistered at once and an interval later, which the other one lasted too.
            await fake.requested(wire.InstanceRequest, 4)
            await wait_all_tasks_blocked()
            sent = Counter(request.service_name for request in fake.sent_of(wire.InstanceRequest))

    assert sent == {"orders": 1, "users": 3}


async def test_a_block_that_leaves_behind_the_deregistration_of_a_new_session_has_nothing_left_to_deregister() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()
    leave_a, leave_b = anyio.Event(), anyio.Event()

    async def hold(registrations: Registrations, instance: Instance, leave: anyio.Event) -> None:
        async with registrations.register(_KEY, (instance,)):
            await leave.wait()

    with anyio.fail_after(5):
        async with _registrations(fake) as registrations, anyio.create_task_group() as task_group:
            task_group.start_soon(hold, registrations, A, leave_a)
            await fake.requested(wire.InstanceRequest)
            task_group.start_soon(hold, registrations, B, leave_b)
            await fake.requested(wire.BatchInstanceRequest)
            await wait_all_tasks_blocked()
            # The first block leaves and its update waits for the server.
            server.held = anyio.Event()
            leave_a.set()
            await fake.requested(wire.InstanceRequest, 2)
            # The new session replays the service, and the last block leaves while that request is on its way.
            fake.connect()
            await fake.requested(wire.InstanceRequest, 3)
            leave_b.set()
            await wait_all_tasks_blocked()
            server.held.set()
            await fake.requested(wire.InstanceRequest, 4)
            await wait_all_tasks_blocked()
            after = server.holding("session-2")

    assert after == {}
    assert [
        (item.session, item.message.type) for item in fake.sent if isinstance(item.message, wire.InstanceRequest)
    ] == [
        ("session-1", "registerInstance"),
        ("session-1", "registerInstance"),
        ("session-2", "registerInstance"),
        ("session-2", "deregisterInstance"),
    ]


async def test_a_block_that_came_and_went_without_a_session_leaves_nothing_to_deregister_on_the_next() -> None:
    fake = FakeRpc()
    FakeNamingServer(fake)

    with anyio.fail_after(5):
        async with _registrations(fake, timeout=0.01) as registrations:
            with pytest.raises(UnavailableError, match=r"No server answered within 0\.01 s"):
                async with registrations.register(_KEY, (A,)):
                    raise AssertionError("entered")
            fake.connect()
            await wait_all_tasks_blocked()

    assert fake.sent == []
