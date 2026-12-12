import math
from collections.abc import Callable
from typing import Any

import anyio
import pytest
from support.fake_lock import ABILITIES, FakeLockServer, connected, open_locks
from support.fake_nacos import PORT_OFFSET, FakeNacos
from support.fake_rpc import FakeRpc, Sent
from support.stateful import stall
from support.tasks import library_tasks, wait_all_tasks_blocked

from asyncnacos.exceptions import LockLostError, ServerError, UnansweredError, UnavailableError, UnsupportedError
from asyncnacos.lock import Lease, LockClient
from asyncnacos.lock.client import Locks
from asyncnacos.protocol import Request, Resource, Response
from asyncnacos.protocol.messages.config import ConfigChangeNotifyRequest
from asyncnacos.protocol.messages.connection import ErrorResponse
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockNotificationRequest,
    LockNotificationResponse,
    LockNotificationType,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
    LockResult,
)
from asyncnacos.utils.backoff import Backoff

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_FAST = Backoff(initial=0.01, maximum=0.05)
_NOT_A_BOOL: Any = "no"
_RENEWAL = "asyncnacos.lock.lease.Lease._keep"
_ACQUIRE, _RELEASE, _CANCEL_WAIT = LockOperation.ACQUIRE, LockOperation.RELEASE, LockOperation.CANCEL_WAIT


async def test_lock_acquires_with_an_owner_of_its_own_and_releases_on_normal_exit() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            async with locks.lock("k", ttl=30.0):
                held = dict(server.holders)
            async with locks.lock("k", ttl=30.0):
                pass

    first, _, second, _ = _owners(fake)
    instance = LockInstance(key="k", expired_time=30000, lock_type="NON_REENTRANT", owner=first)
    assert fake.sent[:2] == [
        Sent(
            message=LockOperationRequest(
                lock_instance=LockInstance(
                    key="k", expired_time=30000, lock_type="NON_REENTRANT", owner=first, wait_time=180000
                ),
                lock_operation_enum=_ACQUIRE,
            ),
            resource=Resource(module="lock", name="k"),
            session="session-1",
        ),
        Sent(
            message=LockOperationRequest(lock_instance=instance, lock_operation_enum=_RELEASE),
            resource=Resource(module="lock", name="k"),
            session="session-1",
        ),
    ]
    assert (held, server.holders, _owners(fake)) == ({"k": first}, {}, [first, first, second, second])
    assert first != second


async def test_a_waiting_lock_acquires_as_soon_as_the_server_notifies_it() -> None:
    fake, server = connected()
    leave, acquired = anyio.Event(), anyio.Event()

    with anyio.fail_after(5):
        async with open_locks(fake, poll=60.0) as locks, anyio.create_task_group() as task_group:
            async with locks.lock("k", ttl=30.0):
                task_group.start_soon(_hold, locks, acquired, leave)
                await fake.requested(LockOperationRequest, 3)
            await acquired.wait()
            leave.set()

    assert (server.operations, _retries(fake)) == (
        [_ACQUIRE, _ACQUIRE, _ACQUIRE, _RELEASE, _ACQUIRE, _RELEASE],
        [False, False, True, True],
    )


async def test_a_waiting_lock_asks_again_after_each_poll_when_no_notification_arrives() -> None:
    fake, server = connected()
    server.notify = False
    leave, acquired = anyio.Event(), anyio.Event()

    with anyio.fail_after(5):
        async with open_locks(fake, poll=0.01) as locks, anyio.create_task_group() as task_group:
            async with locks.lock("k", ttl=30.0):
                task_group.start_soon(_hold, locks, acquired, leave)
                await fake.requested(LockOperationRequest, 2)
            await acquired.wait()
            leave.set()

    assert server.holders == {}


async def test_a_waiter_that_the_server_dropped_from_the_queue_joins_it_again() -> None:
    fake, server = connected()
    server.holders["k"] = "other"
    leave, acquired = anyio.Event(), anyio.Event()

    with anyio.fail_after(5):
        async with open_locks(fake, poll=60.0) as locks, anyio.create_task_group() as task_group:
            task_group.start_soon(_hold, locks, acquired, leave)
            await fake.requested(LockOperationRequest, 2)
            server.queues["k"].clear()
            del server.holders["k"]
            await fake.push(LockNotificationRequest(lock_key="k", owner=_owners(fake)[0]))
            await acquired.wait()
            leave.set()

    assert _retries(fake) == [False, True, True, False]


async def test_a_waiter_joins_the_queue_again_on_the_next_session_when_its_session_ends() -> None:
    fake, server = connected()
    server.holders["k"] = "other"
    leave, acquired = anyio.Event(), anyio.Event()

    with anyio.fail_after(5):
        async with open_locks(fake, poll=60.0) as locks, anyio.create_task_group() as task_group:
            task_group.start_soon(_hold, locks, acquired, leave)
            await fake.requested(LockOperationRequest, 2)
            server.close_connection()
            fake.connect(abilities=ABILITIES)
            await fake.requested(LockOperationRequest, 4)
            del server.holders["k"]
            await fake.push(LockNotificationRequest(lock_key="k", owner=_owners(fake)[0]))
            await acquired.wait()
            leave.set()

    acquisitions = [
        (item.session, (item.message.lock_instance or LockInstance()).waiter_retry)
        for item in fake.sent
        if isinstance(item.message, LockOperationRequest) and item.message.lock_operation_enum is _ACQUIRE
    ]
    assert acquisitions == [
        ("session-1", False),
        ("session-1", True),
        ("session-2", False),
        ("session-2", True),
        ("session-2", True),
    ]
    assert (server.holders, server.strays) == ({}, [])


async def test_a_waiter_whose_session_ends_raises_unavailable_when_no_session_follows_within_the_timeout() -> None:
    fake, server = connected()
    server.holders["k"] = "other"

    with anyio.fail_after(5):
        async with open_locks(fake) as locks, anyio.create_task_group() as task_group:
            task_group.start_soon(_after_requests, fake, 2, server.close_connection)
            with pytest.raises(UnavailableError, match=r"No server was connected within 1\.0 s"):
                await _wait_unless_unavailable(locks, unless=False)

    assert (server.operations, server.strays) == ([_ACQUIRE, _ACQUIRE], [])


async def test_an_acquisition_without_a_wait_whose_time_ran_out_before_it_was_sent_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, server = connected()

    async def slow_check(self: Locks) -> None:
        # The loop is blocked past the timeout of the acquisition, which a session is there for.
        stall(1.5)

    monkeypatch.setattr(Locks, "_check_supported", slow_check)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            await wait_all_tasks_blocked()
            with pytest.raises(
                UnavailableError, match=r"^The time of the acquisition, 1\.0 s, ran out before"
            ) as raised:
                await locks.try_acquire("k", ttl=30.0)

    assert (type(raised.value), server.operations) == (UnavailableError, [])


async def test_waiters_keep_their_places_while_the_lock_is_held_past_their_wait_time() -> None:
    fake, server = connected()
    order: list[str] = []

    async def wait(locks: Locks, name: str) -> None:
        async with locks.lock("k", ttl=30.0):
            order.append(name)

    with anyio.fail_after(5):
        async with (
            open_locks(fake, poll=0.05) as locks,
            anyio.create_task_group() as task_group,
            locks.lock("k", ttl=30.0),
        ):
            for name in ["first", "second", "third"]:
                task_group.start_soon(wait, locks, name)
                await wait_all_tasks_blocked()
            # The server keeps a waiter queued for three polls after it last asked to join.
            await anyio.sleep(0.5)

    assert (order, server.expired) == (["first", "second", "third"], [])


async def test_closing_locks_makes_a_waiting_acquisition_raise_unavailable_at_once() -> None:
    fake, server = connected()
    server.holders["k"] = "other"
    errors: list[Exception] = []

    async def wait(locks: Locks) -> None:
        try:
            async with locks.lock("k", ttl=30.0):
                pass
        except UnavailableError as exc:
            errors.append(exc)

    with anyio.fail_after(5):
        async with (
            fake.open(_unanswered) as rpc,
            anyio.create_task_group() as task_group,
            Locks(rpc, timeout=1.0, backoff=_FAST, poll=60.0) as locks,
        ):
            task_group.start_soon(wait, locks)
            await fake.requested(LockOperationRequest, 2)

    assert [str(error) for error in errors] == ["The client closed while waiting for lock k"]
    assert server.operations == [_ACQUIRE, _ACQUIRE]


async def test_a_grant_answered_after_locks_closed_raises_unavailable_instead_of_returning_a_lease() -> None:
    fake, server = connected()
    server.acquiring = anyio.Event()
    errors: list[Exception] = []

    async def try_acquire(locks: Locks) -> None:
        try:
            await locks.try_acquire("k", ttl=30.0)
        except UnavailableError as exc:
            errors.append(exc)
        else:
            raise AssertionError("took a lease from a closed client")

    with anyio.fail_after(5):
        async with fake.open(_unanswered) as rpc, anyio.create_task_group() as task_group:
            async with Locks(rpc, timeout=1.0, backoff=_FAST) as locks:
                task_group.start_soon(try_acquire, locks)
                await fake.requested(LockOperationRequest)
            # The session is still open, so the server grants the lock, which it frees when the connection closes.
            server.acquiring.set()

    assert [str(error) for error in errors] == ["The client closed while waiting for lock k"]


@pytest.mark.parametrize("entry", ["lock", "acquire", "try_acquire"])
async def test_an_acquisition_after_locks_closed_raises_unavailable_without_sending(entry: str) -> None:
    fake, _ = connected()

    with anyio.fail_after(5):
        async with fake.open(_unanswered) as rpc:
            async with Locks(rpc, timeout=1.0, backoff=_FAST) as locks:
                pass
            with pytest.raises(UnavailableError, match=r"^The client closed$"):
                await _acquire(locks, entry)

    assert fake.sent == []


async def test_a_cancelled_wait_leaves_the_queue_in_the_background_without_releasing() -> None:
    fake, server = connected()
    server.holders["k"] = "other"
    leave, acquired = anyio.Event(), anyio.Event()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(_hold, locks, acquired, leave)
                await fake.requested(LockOperationRequest, 2)
                task_group.cancel_scope.cancel()
            await fake.requested(LockOperationRequest, 3)
            await wait_all_tasks_blocked()

    assert (server.operations, server.holders, server.queues, server.strays, acquired.is_set()) == (
        [_ACQUIRE, _ACQUIRE, _CANCEL_WAIT],
        {"k": "other"},
        {"k": []},
        [],
        False,
    )


@pytest.mark.parametrize("first", ["cancelled", "ended"])
async def test_a_wait_cancelled_while_its_session_ends_raises_nothing_and_sends_nothing(first: str) -> None:
    fake, server = connected()
    server.holders["k"] = "other"

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(locks.acquire, "k", 30.0)
                await fake.requested(LockOperationRequest, 2)
                # Both in one turn of the event loop: the waiter leaves the queue of a session that is ending.
                steps = [task_group.cancel_scope.cancel, server.close_connection]
                for step in steps if first == "cancelled" else reversed(steps):
                    step()
            await wait_all_tasks_blocked()

    assert (server.operations, server.queues) == ([_ACQUIRE, _ACQUIRE], {"k": []})


async def test_a_wait_past_the_timeout_raises_timeout_error_and_leaves_the_queue() -> None:
    fake, server = connected()
    server.holders["k"] = "other"

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with pytest.raises(TimeoutError):
                async with locks.lock("k", ttl=30.0, timeout=0.05):
                    pytest.fail("the lock was held")
            # The head of the queue asks once more at once, then the wait ends at the timeout.
            await fake.requested(LockOperationRequest, 3)
            await wait_all_tasks_blocked()

    assert (server.operations, server.holders, server.queues) == (
        [_ACQUIRE, _ACQUIRE, _CANCEL_WAIT],
        {"k": "other"},
        {"k": []},
    )


async def test_an_acquisition_on_a_session_that_never_answers_keeps_a_bounded_number_of_requests_on_their_way() -> None:
    """Each owner is undone before the next one asks, so the requests on their way never add up."""
    fake = FakeRpc(timeout=0.05)
    fake.connect(abilities=ABILITIES)
    flying: set[int] = set()
    most = 0

    async def never_answer(request: LockOperationRequest) -> Response:
        nonlocal most
        flying.add(id(request))
        most = max(most, len(flying))
        try:
            await anyio.sleep_forever()
        finally:
            flying.discard(id(request))
        raise AssertionError("unreachable")

    fake.answer(LockOperationRequest, never_answer)

    with anyio.fail_after(5):
        # Both what undoes an owner and its place in the queue last three tenths of a second.
        async with open_locks(fake, poll=0.1) as locks:
            with anyio.move_on_after(1.0):
                await locks.acquire("k", ttl=0.3)
            await wait_all_tasks_blocked()

    acquisitions = _operations(fake).count(_ACQUIRE)
    # The request of an owner, or the two that undo it: its release and its leaving of the queue.
    assert most == 2
    # A new owner asks only once the server keeps nothing of the last, a few times in a second.
    assert 2 <= acquisitions <= 4
    assert len(set(_owners(fake))) == acquisitions


async def test_an_acquire_whose_request_gets_no_answer_ends_at_its_timeout_and_is_undone() -> None:
    fake = FakeRpc(timeout=10.0)
    server = FakeLockServer(fake)
    server.acquiring = anyio.Event()
    fake.connect(abilities=ABILITIES)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            started = anyio.current_time()
            with pytest.raises(TimeoutError):
                await locks.acquire("k", ttl=30.0, timeout=0.1)
            waited = anyio.current_time() - started
            # The request that the timeout cut may still be granted, so its owner is undone.
            server.acquiring.set()
            await fake.requested(LockOperationRequest, 3)
            await wait_all_tasks_blocked()

    assert waited < 1.0
    assert (set(_operations(fake)), len(fake.sent), server.holders, len(set(_owners(fake)))) == (
        {_ACQUIRE, _RELEASE, _CANCEL_WAIT},
        3,
        {},
        1,
    )


async def test_the_time_of_an_acquisition_without_a_wait_starts_before_it_looks_for_the_server() -> None:
    fake = FakeRpc(timeout=10.0)
    server = FakeLockServer(fake)
    server.acquiring = anyio.Event()

    with anyio.fail_after(5):
        async with (
            fake.open(_unanswered) as rpc,
            Locks(rpc, timeout=0.4, backoff=_FAST) as locks,
            anyio.create_task_group() as task_group,
        ):
            task_group.start_soon(_after_delay, 0.3, lambda: fake.connect(abilities=ABILITIES))
            started = anyio.current_time()
            # The server was there and did not answer, which the error says.
            with pytest.raises(UnansweredError, match="Lock k got no answer before its acquisition ran out of time"):
                await locks.try_acquire("k", ttl=30.0)
            waited = anyio.current_time() - started

    # The timeout of the client in all, not once for a server and once more for its answer.
    assert 0.35 < waited < 0.6


async def test_the_timeout_covers_a_wait_for_a_session() -> None:
    fake = FakeRpc(timeout=5.0)
    FakeLockServer(fake)

    with anyio.fail_after(1):
        async with open_locks(fake) as locks:
            with pytest.raises(TimeoutError):
                async with locks.lock("k", ttl=30.0, timeout=0.05):
                    pytest.fail("the lock was held")

    assert fake.sent == []


async def test_the_timeout_limits_the_wait_alone_never_the_block() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks, locks.lock("k", ttl=30.0, timeout=0.05):
            await anyio.sleep(0.1)

    assert (server.operations, server.holders) == ([_ACQUIRE, _RELEASE], {})


@pytest.mark.parametrize(
    ("free", "answered", "operations", "holders", "strays"),
    [
        pytest.param(True, True, [_ACQUIRE] * 3 + [_RELEASE], {}, 0, id="granted"),
        pytest.param(False, True, [_ACQUIRE] * 3 + [_CANCEL_WAIT], {"k": "other"}, 0, id="queued"),
        # Without an answer, the server may have granted the lock, or kept the waiter in the queue.
        pytest.param(False, False, [_ACQUIRE] * 3 + [_RELEASE, _CANCEL_WAIT], {"k": "other"}, 1, id="unanswered"),
    ],
)
async def test_a_waiter_cancelled_during_an_acquisition_undoes_what_the_answer_leaves(
    free: bool, answered: bool, operations: list[LockOperation], holders: dict[str, str], strays: int
) -> None:
    fake, server = connected()
    server.holders["k"] = "other"

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(_wait_unless_unavailable, locks)
                await fake.requested(LockOperationRequest, 2)
                server.acquiring = anyio.Event()
                if free:
                    del server.holders["k"]
                await fake.push(LockNotificationRequest(lock_key="k", owner=_owners(fake)[0]))
                await fake.requested(LockOperationRequest, 3)
                task_group.cancel_scope.cancel()
                # Unanswered, the acquisition times out after the 0.2 seconds of the fake.
                if answered:
                    server.acquiring.set()
            await fake.requested(LockOperationRequest, len(operations))
            await wait_all_tasks_blocked()

    assert (server.operations, server.holders, server.queues) == (operations, holders, {"k": []})
    # The release of a lock that the server did not grant changes nothing.
    assert server.strays == _owners(fake)[:strays]


async def test_a_poll_that_the_server_fails_raises_and_undoes_what_the_server_may_hold() -> None:
    fake, server = connected()
    server.holders["k"] = "other"

    async def fail_the_poll(request: LockOperationRequest) -> Response | ServerError:
        # The waiter joins the queue, retries at once as its head, then asks again after each poll.
        if len(fake.sent) == 3:
            return ServerError("boom", code=500)
        return await server.operate(request)

    fake.answer(LockOperationRequest, fail_the_poll)

    with anyio.fail_after(5):
        async with open_locks(fake, poll=0.01) as locks:
            with pytest.raises(ServerError, match="boom"):
                async with locks.lock("k", ttl=30.0):
                    pytest.fail("the lock was held")
            await fake.requested(LockOperationRequest, 5)
            await wait_all_tasks_blocked()

    # The server may have failed after it granted the lock, so the lock is released as well.
    assert (_operations(fake), server.queues) == ([_ACQUIRE] * 3 + [_RELEASE, _CANCEL_WAIT], {"k": []})


@pytest.mark.parametrize("entry", ["lock", "acquire", "try_acquire"])
async def test_an_acquisition_that_the_server_fails_after_granting_it_raises_and_releases_the_lock(entry: str) -> None:
    fake, server = connected()

    async def grant_then_fail(request: LockOperationRequest) -> Response | ServerError:
        response = await server.operate(request)
        # As a Raft write that timed out after the server applied it.
        return ServerError("boom", code=500) if request.lock_operation_enum is _ACQUIRE else response

    fake.answer(LockOperationRequest, grant_then_fail)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with pytest.raises(ServerError, match="boom"):
                await _acquire(locks, entry)
            held = dict(server.holders)
            await fake.requested(LockOperationRequest, 2)
            await wait_all_tasks_blocked()

    assert (list(held), server.holders, server.strays, _operations(fake)[:2]) == (["k"], {}, [], [_ACQUIRE, _RELEASE])


@pytest.mark.parametrize("entry", ["lock", "acquire", "try_acquire"])
async def test_an_acquisition_without_an_answer_is_released_and_tried_again_as_a_new_owner_on_its_session(
    entry: str,
) -> None:
    fake, server = connected()

    async def grant_once_without_an_answer(request: LockOperationRequest) -> Response:
        response = await server.operate(request)
        if len(fake.sent) == 1:
            await anyio.sleep_forever()
        return response

    fake.answer(LockOperationRequest, grant_once_without_an_answer)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            lease = await _acquire(locks, entry)
            # A lease that no block held is still to release.
            if lease is not None and lease.held:
                await lease.release()
            await wait_all_tasks_blocked()

    first, second = dict.fromkeys(_owners(fake))
    steps = [
        (operation, owner)
        for operation, owner in zip(_operations(fake), _owners(fake), strict=True)
        if operation is not _CANCEL_WAIT
    ]
    # The server granted the lock to the first owner, whose request timed out on a session that stays open; the
    # release of that owner, which is no stray, lets the second one acquire the lock.
    assert steps == [(_ACQUIRE, first), (_RELEASE, first), (_ACQUIRE, second), (_RELEASE, second)]
    assert (lease is not None, server.holders, server.strays) == (True, {}, [])
    assert {item.session for item in fake.sent} == {"session-1"}


async def test_an_acquisition_without_a_wait_raises_unavailable_once_the_timeout_passed_while_sessions_end() -> None:
    fake, server = connected()

    async def reconnect() -> None:
        await anyio.sleep(0.015)
        fake.connect(abilities=ABILITIES)

    async def end_the_session(request: LockOperationRequest) -> Response:
        # The next session comes a while later, so that the timeout passes while the acquisition waits for one.
        fake.drop()
        task_group.start_soon(reconnect)
        return await server.operate(request)

    fake.answer(LockOperationRequest, end_the_session)

    with anyio.fail_after(5):
        async with (
            anyio.create_task_group() as task_group,
            fake.open(_unanswered) as rpc,
            Locks(rpc, timeout=0.05, backoff=_FAST) as locks,
        ):
            # The server was there, so the error is that of the last request, which lost its session.
            with pytest.raises(UnansweredError, match=r"^LockOperationRequest lost its session session-\d+$"):
                await locks.try_acquire("k", ttl=30.0)

    assert len(fake.sent) > 1


@pytest.mark.parametrize("entry", ["acquire", "try_acquire"])
async def test_an_acquisition_whose_session_changes_before_the_answer_is_held_on_the_next_session(entry: str) -> None:
    fake = FakeRpc(timeout=1.0)
    server = FakeLockServer(fake)
    fake.connect(abilities=ABILITIES)
    moved = anyio.Event()

    async def held_once(request: LockOperationRequest) -> Response:
        if len(fake.sent) == 1:
            await moved.wait()
        # A request still on its way when its session changes is answered on the next one, unless it was sent on
        # its own session alone.
        return await server.operate(request)

    async def move() -> None:
        await fake.requested(LockOperationRequest)
        fake.connect(abilities=ABILITIES)
        moved.set()

    fake.answer(LockOperationRequest, held_once)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks, anyio.create_task_group() as task_group:
            task_group.start_soon(move)
            lease = await getattr(locks, entry)("k", ttl=30.0)
            assert lease is not None
            # The end of the first session reaches the lock client meanwhile.
            await wait_all_tasks_blocked()
            held = dict(server.holders)
            await lease.release()

    assert lease is not None
    assert [(_operations(fake)[index], item.session) for index, item in enumerate(fake.sent)] == [
        (_ACQUIRE, "session-1"),
        (_ACQUIRE, "session-2"),
        (_RELEASE, "session-2"),
    ]
    # The request that lost its session may have reached the server, so the acquisition goes on as a new owner.
    assert (held, server.holders, server.strays) == ({"k": _owners(fake)[1]}, {}, [])
    assert _owners(fake)[0] != _owners(fake)[1]


async def test_lock_raises_unsupported_on_a_server_without_locks() -> None:
    fake = FakeRpc()
    FakeLockServer(fake)
    fake.connect(abilities={"supportPersistentInstanceByGrpc": True})

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with pytest.raises(UnsupportedError, match=r"Nacos 3\.3"):
                async with locks.lock("k", ttl=30.0):
                    pass
            with pytest.raises(UnsupportedError, match=r"Nacos 3\.3"):
                await locks.try_acquire("k", ttl=30.0)

    assert fake.sent == []


@pytest.mark.parametrize("entry", ["lock", "try_acquire"])
async def test_an_acquisition_answered_without_a_lock_result_raises_unsupported(entry: str) -> None:
    fake = FakeRpc()
    # An answer without a lock result, which no Nacos 3.3 server sends.
    fake.answer(LockOperationRequest, LockOperationResponse(result=True))
    fake.connect(abilities=ABILITIES)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with pytest.raises(UnsupportedError, match=r"Nacos 3\.3"):
                await _acquire(locks, entry)
            await wait_all_tasks_blocked()

    assert _operations(fake) == [_ACQUIRE]


async def test_acquire_returns_a_lease_that_is_renewed_until_it_is_released() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            lease = await locks.acquire("k", ttl=30.0)
            await fake.requested(LockOperationRequest, 3)
            held = (lease.held, lease.key, dict(server.holders))
            await lease.release()
            await wait_all_tasks_blocked()
            tasks = library_tasks()

    assert held == (True, "k", {"k": _owners(fake)[0]})
    assert (lease.held, server.holders, _RENEWAL in tasks) == (False, {}, False)
    assert (server.operations[:3], server.operations[-1]) == (
        [_ACQUIRE, LockOperation.RENEW, LockOperation.RENEW],
        _RELEASE,
    )


async def test_acquire_waits_until_the_holder_releases_the_lock() -> None:
    fake, server = connected()
    leases: list[Lease] = []
    acquired = anyio.Event()

    async def acquire(locks: Locks) -> None:
        leases.append(await locks.acquire("k", ttl=30.0))
        acquired.set()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks, anyio.create_task_group() as task_group:
            first = await locks.acquire("k", ttl=30.0)
            task_group.start_soon(acquire, locks)
            await fake.requested(LockOperationRequest, 3)
            waiting = leases[:]
            await first.release()
            await acquired.wait()
            held = ([lease.held for lease in leases], dict(server.holders))

    assert (waiting, held) == ([], ([True], {"k": _owners(fake)[1]}))


async def test_an_acquire_past_its_timeout_raises_timeout_error_and_leaves_the_queue() -> None:
    fake, server = connected()
    server.holders["k"] = "other"

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with pytest.raises(TimeoutError):
                await locks.acquire("k", ttl=30.0, timeout=0.05)
            await fake.requested(LockOperationRequest, 3)
            await wait_all_tasks_blocked()

    assert (server.operations, server.queues) == ([_ACQUIRE, _ACQUIRE, _CANCEL_WAIT], {"k": []})


async def test_try_acquire_returns_none_without_waiting_while_another_owner_holds_the_lock() -> None:
    fake, server = connected()
    server.holders["k"] = "other"

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            lease = await locks.try_acquire("k", ttl=30.0)

    assert (lease, server.operations, server.queues) == (None, [_ACQUIRE], {"k": []})
    assert [request.lock_instance for request in fake.sent_of(LockOperationRequest)] == [
        LockInstance(key="k", expired_time=30000, lock_type="NON_REENTRANT", owner=_owners(fake)[0])
    ]


async def test_try_acquire_returns_a_lease_of_a_free_lock_that_release_releases() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            lease = await locks.try_acquire("k", ttl=30.0)
            assert lease is not None
            held = (lease.held, dict(server.holders))
            await lease.release()

    assert (held, lease.held, server.operations) == ((True, {"k": _owners(fake)[0]}), False, [_ACQUIRE, _RELEASE])


@pytest.mark.parametrize("entry", ["acquire", "try_acquire"])
async def test_an_acquire_cancelled_while_the_server_grants_the_lock_releases_it_in_the_background(entry: str) -> None:
    fake, server = connected()
    server.acquiring = anyio.Event()
    leases: list[Lease | None] = []

    async def acquire(locks: Locks) -> None:
        leases.append(await _acquire(locks, entry))

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(acquire, locks)
                await fake.requested(LockOperationRequest)
                task_group.cancel_scope.cancel()
                server.acquiring.set()
            await fake.requested(LockOperationRequest, 2)
            await wait_all_tasks_blocked()

    # The caller never got the lease, so nobody else could release it.
    assert (leases, server.operations, server.holders) == ([], [_ACQUIRE, _RELEASE], {})


async def test_closing_locks_loses_the_leases_that_acquire_returned_and_ends_their_renewal() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with fake.open(_unanswered) as rpc:
            async with Locks(rpc, timeout=1.0, backoff=_FAST, renew_every=0.01) as locks:
                lease = await locks.acquire("k", ttl=30.0)
                await fake.requested(LockOperationRequest, 2)
            tasks = library_tasks()
            with pytest.raises(LockLostError, match=r"^Lock k was lost: the client closed$"):
                await lease.release()

    assert (lease.held, tasks, _RELEASE in server.operations) == (False, [], False)


@pytest.mark.parametrize(
    ("arguments", "match"),
    [
        pytest.param({"timeout": -1}, r"\$\.timeout", id="client-args"),
        pytest.param({"app_name": "x"}, "app_name", id="unknown"),
        # The server names locks across namespaces, and the client keeps no local copy of them.
        pytest.param({"namespace": "dev"}, "unknown field `namespace`", id="namespace"),
        pytest.param({"storage": None}, "unknown field `storage`", id="storage"),
    ],
)
def test_the_constructor_validates_its_arguments(arguments: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        LockClient(servers=["127.0.0.1"], **arguments)


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_the_entry_points_validate_their_arguments_before_sending(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _client(nacos) as client:
            with pytest.raises(ValueError, match=r"\$\.key"):
                client.lock("")
            with pytest.raises(ValueError, match=r"\$\.ttl"):
                await client.try_acquire("k", ttl=0)
            # The server keeps a lock for 1800 seconds at most, whatever TTL it is given.
            with pytest.raises(ValueError, match=r"\$\.ttl"):
                client.lock("k", ttl=1800.5)
            with pytest.raises(ValueError, match=r"\$\.ttl"):
                await client.try_acquire("k", ttl=math.inf)
            with pytest.raises(ValueError, match=r"\$\.renew"):
                client.lock("k", renew=_NOT_A_BOOL)
            with pytest.raises(ValueError, match=r"\$\.timeout"):
                client.lock("k", timeout=0)
            with pytest.raises(ValueError, match=r"\$\.timeout"):
                await client.acquire("k", timeout=0)
            with pytest.raises(ValueError, match=r"\$\.key"):
                await client.try_acquire("")

    assert [name for name in nacos.received_types() if name.startswith("Lock")] == []


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_the_client_acquires_and_releases_leases_without_a_block(nacos: FakeNacos) -> None:
    operations: list[LockOperation | None] = []

    def grant(request: LockOperationRequest, headers: object) -> Response:
        operations.append(request.lock_operation_enum)
        return LockOperationResponse(result=True, lock_result=LockResult(success=True, reentrant_count=1))

    nacos.handle(LockOperationRequest, grant)
    with anyio.fail_after(5):
        async with _client(nacos) as client:
            waited = await client.acquire("k", timeout=1.0)
            tried = await client.try_acquire("j", renew=False)
            assert tried is not None
            held = (waited.held, tried.held)
            await waited.release()
            await tried.release()

    assert (held, waited.held, tried.held, operations) == (
        (True, True),
        False,
        False,
        [_ACQUIRE, _ACQUIRE, _RELEASE, _RELEASE],
    )


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_an_acquisition_that_the_server_did_not_take_asks_again_on_the_next_connection_and_undoes_nothing(
    nacos: FakeNacos,
) -> None:
    operations: list[LockOperation | None] = []

    def unregistered_once(request: LockOperationRequest, headers: object) -> Response:
        operations.append(request.lock_operation_enum)
        if len(operations) == 1:
            # The server no longer knows the connection, so it did nothing, and the client replaces the connection.
            return ErrorResponse(result_code=500, error_code=301, message="Connection is unregistered.")
        return LockOperationResponse(result=True, lock_result=LockResult(success=True, reentrant_count=1))

    nacos.handle(LockOperationRequest, unregistered_once)
    with anyio.fail_after(5):
        async with _client(nacos) as client:
            lease = await client.acquire("k")
            await lease.release()

    assert (operations, len(nacos.connections)) == ([_ACQUIRE, _ACQUIRE, _RELEASE], 2)


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_the_client_labels_its_connection_and_wakes_a_waiting_lock_on_a_notification(nacos: FakeNacos) -> None:
    acquisitions: list[LockInstance] = []
    queued, leave, acquired = anyio.Event(), anyio.Event(), anyio.Event()
    nacos.handle(LockOperationRequest, lambda request, headers: _queue_once(request, acquisitions, queued))

    # The client polls every 5 seconds, so only the notification can wake it within the limit.
    with anyio.fail_after(3):
        async with _client(nacos) as client, anyio.create_task_group() as task_group:
            task_group.start_soon(_hold, client, acquired, leave)
            await queued.wait()
            connection = await nacos.connected()
            notification = LockNotificationRequest(
                lock_key="k", owner=acquisitions[0].owner, notification_type=LockNotificationType.AVAILABLE
            )
            answer = await connection.push(notification)
            await acquired.wait()
            leave.set()

    assert answer == LockNotificationResponse(request_id=answer.request_id)
    assert (connection.setup.labels or {}).get("module") == "lock"
    assert [instance.waiter_retry for instance in acquisitions] == [False, True]


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_lock_raises_unsupported_when_the_server_has_no_locks() -> None:
    async with FakeNacos(abilities={"supportPersistentInstanceByGrpc": True}) as nacos:
        with anyio.fail_after(5):
            async with _client(nacos) as client:
                with pytest.raises(UnsupportedError, match="Nacos 3"):
                    async with client.lock("k"):
                        pass

    assert [name for name in nacos.received_types() if name.startswith("Lock")] == []


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_a_method_outside_the_block_raises_runtime_error(nacos: FakeNacos) -> None:
    client = _client(nacos)
    with pytest.raises(RuntimeError, match="inside its async with block"):
        client.lock("k")
    with anyio.fail_after(5):
        async with client:
            pass

    with pytest.raises(RuntimeError, match="inside its async with block"):
        await client.acquire("k")
    with pytest.raises(RuntimeError, match="inside its async with block"):
        await client.try_acquire("k")


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_entering_the_client_while_it_is_open_raises(nacos: FakeNacos) -> None:
    client = _client(nacos)

    with anyio.fail_after(5):
        async with client:
            with pytest.raises(RuntimeError, match="LockClient is already open"):
                async with client:
                    raise AssertionError
            healthy = await client.is_healthy()

    assert healthy


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_closing_the_client_ends_its_tasks(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _client(nacos):
            pass
        tasks = library_tasks()

    assert tasks == []


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_an_exception_of_the_block_reaches_the_caller_unwrapped(nacos: FakeNacos) -> None:
    with anyio.fail_after(5), pytest.raises(LookupError, match="mine"):
        async with _client(nacos):
            raise LookupError("mine")

    assert library_tasks() == []


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_a_cancelled_client_releases_everything_at_once(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        with anyio.CancelScope() as scope:
            async with _client(nacos):
                scope.cancel()
                await anyio.sleep_forever()
        tasks = library_tasks()

    assert tasks == []


async def _unanswered(request: Request[Any]) -> Response | None:
    return None


def _operations(fake: FakeRpc) -> list[LockOperation | None]:
    return [request.lock_operation_enum for request in fake.sent_of(LockOperationRequest)]


def _owners(fake: FakeRpc) -> list[str | None]:
    return [(request.lock_instance or LockInstance()).owner for request in fake.sent_of(LockOperationRequest)]


def _retries(fake: FakeRpc) -> list[bool]:
    return [
        (request.lock_instance or LockInstance()).waiter_retry
        for request in fake.sent_of(LockOperationRequest)
        if request.lock_operation_enum is LockOperation.ACQUIRE
    ]


def _client(nacos: FakeNacos) -> LockClient:
    return LockClient(servers=[str(nacos.address)], grpc_port_offset=PORT_OFFSET, timeout=2.0)


async def _acquire(locks: Locks, entry: str) -> Lease | None:
    """Acquire lock `k` by the entry point called `entry`, of a block or not, and return its lease."""
    if entry in ("acquire", "try_acquire"):
        return await getattr(locks, entry)("k", ttl=30.0)
    async with getattr(locks, entry)("k", ttl=30.0) as lease:
        return lease


async def _hold(locks: Locks | LockClient, acquired: anyio.Event, leave: anyio.Event) -> None:
    async with locks.lock("k", ttl=30.0):
        acquired.set()
        await leave.wait()


async def _wait_unless_unavailable(locks: Locks, *, unless: bool = True) -> None:
    try:
        async with locks.lock("k", ttl=30.0):
            await anyio.sleep_forever()
    except UnavailableError:
        if not unless:
            raise


async def _after_delay(seconds: float, action: Callable[[], object]) -> None:
    await anyio.sleep(seconds)
    action()


async def _after_requests(fake: FakeRpc, count: int, action: Callable[[], object]) -> None:
    await fake.requested(LockOperationRequest, count)
    action()


def _queue_once(request: LockOperationRequest, acquisitions: list[LockInstance], queued: anyio.Event) -> Response:
    instance = request.lock_instance or LockInstance()
    if request.lock_operation_enum is not LockOperation.ACQUIRE:
        return LockOperationResponse(result=True, lock_result=LockResult(success=True))
    acquisitions.append(instance)
    if len(acquisitions) == 1:
        queued.set()
        return LockOperationResponse(result=False, lock_result=LockResult(wait_position=0))
    return LockOperationResponse(result=True, lock_result=LockResult(success=True, reentrant_count=1))


# FakeNacos serves gRPC, which a VirtualLoop never polls.
@pytest.mark.virtual_clock(False)
async def test_a_push_of_another_service_gets_no_answer(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _client(nacos):
            connection = await nacos.connected()
            with pytest.raises(TimeoutError):
                await connection.push(ConfigChangeNotifyRequest(), timeout=0.2)


def test_a_notification_for_an_owner_that_is_not_waiting_changes_nothing() -> None:
    fake = FakeRpc()
    locks = Locks(fake, timeout=1.0, backoff=_FAST)

    locks.notified("nobody")

    assert fake.sent_of(LockOperationRequest) == []


def test_repr_names_the_servers() -> None:
    assert repr(LockClient(servers=["127.0.0.1"])) == "LockClient(servers=StaticServers(['127.0.0.1:8848']))"
