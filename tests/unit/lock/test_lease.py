import logging
import time
import traceback
from collections import Counter
from collections.abc import Callable
from contextlib import suppress
from typing import Any

import anyio
import pytest
from support.fake_lock import ABILITIES, FakeLockServer, connected, open_locks
from support.fake_rpc import FakeRpc
from support.tasks import library_tasks, wait_all_tasks_blocked

from asyncnacos.exceptions import AuthError, LockLostError, NacosError, ServerError, UnavailableError
from asyncnacos.lock.client import Locks
from asyncnacos.lock.lease import Holdings
from asyncnacos.protocol import Request, Response
from asyncnacos.protocol.messages.connection import ErrorResponse
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
    LockResult,
)
from asyncnacos.utils.backoff import Backoff

pytestmark = pytest.mark.anyio

_RENEWAL = "asyncnacos.lock.lease.Lease._keep"
_ACQUIRE, _RELEASE, _RENEW = LockOperation.ACQUIRE, LockOperation.RELEASE, LockOperation.RENEW


async def test_renewal_runs_while_the_lock_is_held_at_most_renew_every_apart() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            async with locks.lock("k", ttl=30.0):
                await fake.requested(LockOperationRequest, 3)
                held = dict(server.holders)
            tasks = library_tasks()

    owner = _owner(fake)
    assert server.operations[:3] == [_ACQUIRE, _RENEW, _RENEW]
    assert (held, _RENEWAL in tasks) == ({"k": owner}, False)
    assert {request.lock_instance for request in fake.sent_of(LockOperationRequest)[1:3]} == {
        LockInstance(key="k", expired_time=30000, lock_type="NACOS_LOCK", owner=owner)
    }


async def test_releasing_inside_the_block_releases_once_and_ends_the_renewal() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks, locks.lock("k", ttl=30.0) as lease:
            await wait_all_tasks_blocked()
            renewing = _RENEWAL in library_tasks()
            await lease.release()
            await lease.release()
            await wait_all_tasks_blocked()
            tasks = library_tasks()

    assert (server.operations, server.holders) == ([_ACQUIRE, _RELEASE], {})
    assert (renewing, _RENEWAL in tasks) == (True, False)


async def test_held_is_true_until_the_lease_is_released() -> None:
    fake, _ = connected()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            async with locks.lock("k", ttl=30.0) as lease:
                during = lease.held
            after = lease.held

    assert (during, after) == (True, False)


async def test_a_lease_whose_ttl_ran_out_while_the_loop_was_blocked_is_not_held_and_its_release_raises() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            lease = await locks.acquire("k", ttl=0.2)
            before = lease.held
            # No task runs during a blocking call, so the client has not noticed the loss yet.
            time.sleep(0.25)
            after = (lease.held, repr(lease))
            with pytest.raises(LockLostError, match=r"^Lock k was lost: its TTL ran out without renewal$"):
                await lease.release()
            await wait_all_tasks_blocked()

    assert (before, after, repr(lease)) == (True, (False, "Lease('k', held)"), "Lease('k', lost)")
    # No renewal was sent, so the server freed the lock by itself: nothing is left to release.
    assert server.operations == [_ACQUIRE]


async def test_a_block_cancelled_from_outside_is_renewed_and_may_lose_its_lease_while_its_shielded_body_runs() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            with anyio.CancelScope() as scope:
                async with locks.lock("k", ttl=30.0) as lease:
                    scope.cancel()
                    with anyio.CancelScope(shield=True):
                        await fake.requested(LockOperationRequest, len(fake.sent) + 2)
                        renewed = lease.held
                        server.holders["k"] = "other"
                        # The renewal on its way, or the next one, finds the lock taken.
                        while lease.held:
                            await wait_all_tasks_blocked()
            await wait_all_tasks_blocked()

    assert (renewed, scope.cancelled_caught, repr(lease)) == (True, True, "Lease('k', lost)")
    assert (_RELEASE in server.operations, server.strays) == (False, [])


async def test_held_may_be_read_from_another_thread() -> None:
    fake, _ = connected()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            lease = await locks.acquire("k", ttl=30.0)
            during = await anyio.to_thread.run_sync(lambda: lease.held)
            await lease.release()
            after = await anyio.to_thread.run_sync(lambda: lease.held)

    assert (during, after) == (True, False)


async def test_losing_a_lease_that_acquire_returned_cancels_nothing_and_its_release_raises_lock_lost(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake, server = connected()

    with anyio.fail_after(5), caplog.at_level(logging.WARNING, logger="asyncnacos.lock.lease"):
        async with open_locks(fake, renew_every=0.01) as locks:
            lease = await locks.acquire("k", ttl=30.0)
            server.holders["k"] = "other"
            await fake.requested(LockOperationRequest, 2)
            # The task that acquired the lease runs on: nothing cancels it.
            await wait_all_tasks_blocked()
            held = lease.held
            # A lost lease stays lost: every release says so.
            for _ in range(2):
                with pytest.raises(LockLostError, match=r"^Lock k was lost: the server says"):
                    await lease.release()
            await wait_all_tasks_blocked()
            tasks = library_tasks()

    assert (held, server.operations, server.strays, _RENEWAL in tasks) == (False, [_ACQUIRE, _RENEW], [], False)
    assert [record.getMessage().split(":")[0] for record in caplog.records] == ["Lost lock k"]


async def test_without_renewal_a_lease_that_acquire_returned_is_lost_when_its_ttl_runs_out() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            lease = await locks.acquire("k", ttl=0.1, renew=False)
            while lease.held:
                await anyio.sleep(0.01)
            with pytest.raises(LockLostError, match=r"^Lock k was lost: its TTL ran out without renewal$"):
                await lease.release()

    assert server.operations == [_ACQUIRE]


async def test_losing_the_lease_cancels_the_body_and_the_block_raises_lock_lost() -> None:
    fake, server = connected()
    entered = anyio.Event()

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks, anyio.create_task_group() as task_group:
            task_group.start_soon(_after, entered, lambda: server.holders.update(k="other"))
            with pytest.raises(LockLostError, match=r"^Lock k was lost: the server says") as caught:
                await _hold_forever(locks, entered)

    assert "CancelledError" not in "".join(traceback.format_exception(caught.value))
    assert (server.operations, server.holders, server.strays) == ([_ACQUIRE, _RENEW], {"k": "other"}, [])


@pytest.mark.parametrize("renew", [True, False], ids=["renewed", "not-renewed"])
async def test_the_end_of_the_session_that_acquired_a_lease_loses_it_at_once(renew: bool) -> None:
    fake, server = connected()
    entered = anyio.Event()

    # Far below the TTL, so only the end of the session can end the block.
    with anyio.fail_after(5):
        async with open_locks(fake) as locks, anyio.create_task_group() as task_group:
            task_group.start_soon(_after, entered, server.close_connection)
            with pytest.raises(LockLostError, match=r"^Lock k was lost: the connection that held it closed$"):
                await _hold_forever(locks, entered, ttl=60.0, renew=renew)

    assert (server.operations, server.holders, server.strays) == ([_ACQUIRE], {}, [])


async def test_a_renewal_that_hangs_past_the_ttl_still_cancels_the_body_when_the_ttl_runs_out() -> None:
    fake = FakeRpc(timeout=10.0)
    server = FakeLockServer(fake)
    server.renewing = anyio.Event()
    fake.connect(abilities=ABILITIES)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with pytest.raises(LockLostError, match="its TTL ran out without renewal"):
                await _hold_forever(locks, anyio.Event(), ttl=0.3)
            await fake.requested(LockOperationRequest, 3)
            await wait_all_tasks_blocked()

    # The renewal without an answer may have reached the server, which then keeps the lock for its TTL again.
    assert (server.operations, server.holders, server.strays) == ([_ACQUIRE, _RENEW, _RELEASE], {}, [])


async def test_a_lease_is_lost_when_the_server_keeps_refusing_renewals_until_its_ttl_runs_out() -> None:
    fake, server = connected()

    async def refusing_renewal(request: LockOperationRequest) -> Response:
        if request.lock_operation_enum is _RENEW:
            return ErrorResponse(result_code=500, error_code=500, message="Renewal failed")
        return await server.operate(request)

    fake.answer(LockOperationRequest, refusing_renewal)

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            with pytest.raises(LockLostError, match="its TTL ran out without renewal"):
                await _hold_forever(locks, anyio.Event(), ttl=0.3)

    assert (_operations(fake).count(_RENEW) > 1, server.strays) == (True, [])


async def test_a_renewal_that_fails_without_an_answer_is_retried_and_keeps_the_lease() -> None:
    fake, server = connected()
    failures: list[Response | UnavailableError] = [UnavailableError("no answer")]

    async def flaky(request: LockOperationRequest) -> Response | UnavailableError:
        if request.lock_operation_enum is _RENEW and failures:
            return failures.pop()
        return await server.operate(request)

    fake.answer(LockOperationRequest, flaky)

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks, locks.lock("k", ttl=30.0):
            await fake.requested(LockOperationRequest, 3)

    assert (_operations(fake)[:3], _operations(fake)[-1], server.holders) == ([_ACQUIRE, _RENEW, _RENEW], _RELEASE, {})


async def test_without_renewal_the_lease_is_lost_when_its_ttl_runs_out() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            with pytest.raises(LockLostError, match=r"^Lock k was lost: its TTL ran out without renewal$"):
                await _hold_forever(locks, anyio.Event(), ttl=0.1, renew=False)

    assert (server.operations, server.holders) == ([_ACQUIRE], {"k": _owner(fake)})


async def test_without_renewal_leaving_early_releases_the_lock() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks, locks.try_lock("k", ttl=30.0, renew=False) as lease:
            pass

    assert (lease is not None, server.operations, server.holders) == (True, [_ACQUIRE, _RELEASE], {})


async def test_closing_locks_cancels_a_running_block_with_lock_lost_and_leaves_the_lock_to_the_connection() -> None:
    fake, server = connected()
    entered = anyio.Event()
    errors: list[LockLostError] = []

    async def hold(locks: Locks) -> None:
        try:
            await _hold_forever(locks, entered)
        except LockLostError as exc:
            errors.append(exc)

    with anyio.fail_after(5):
        async with (
            fake.open(_unanswered) as rpc,
            anyio.create_task_group() as task_group,
            Locks(rpc, timeout=1.0, backoff=_FAST, renew_every=0.01) as locks,
        ):
            task_group.start_soon(hold, locks)
            await entered.wait()
        tasks = library_tasks()

    assert ([str(error) for error in errors], server.operations, tasks) == (
        ["Lock k was lost: the client closed"],
        [_ACQUIRE],
        [],
    )


async def test_a_normal_exit_after_an_unnoticed_loss_raises_lock_lost_without_releasing() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            with pytest.raises(LockLostError, match=r"^Lock k was lost: the server says"):
                await _hold_through_loss(locks, fake, server)

    assert (server.operations, server.holders, server.strays) == ([_ACQUIRE, _RENEW], {"k": "other"}, [])


async def test_an_exception_of_the_body_wins_over_a_loss() -> None:
    fake, server = connected()

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            with pytest.raises(LookupError, match=r"Lease\('k', lost\)"):
                await _hold_through_loss(locks, fake, server, raising=True)

    assert (server.operations, server.strays) == ([_ACQUIRE, _RENEW], [])


async def test_an_outer_cancellation_propagates_as_a_cancellation_even_after_a_loss() -> None:
    fake, server = connected()
    reached = False

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            with anyio.CancelScope() as scope:
                async with locks.lock("k", ttl=30.0) as lease:
                    await _lose_shielded(fake, server)
                    scope.cancel()
                    await anyio.sleep(0)
                reached = True

    assert (scope.cancelled_caught, reached, repr(lease), server.strays) == (True, False, "Lease('k', lost)", [])


@pytest.mark.parametrize("raising", [False, True], ids=["cancellation", "exception"])
async def test_leaving_by_an_exception_or_a_cancellation_returns_at_once_and_releases_in_the_background(
    raising: bool,
) -> None:
    fake, server = connected()
    server.releasing = anyio.Event()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with anyio.CancelScope() as scope, suppress(LookupError):
                async with locks.lock("k", ttl=30.0):
                    if raising:
                        raise LookupError("mine")
                    scope.cancel()
                    await anyio.sleep_forever()
            server.releasing.set()
            await fake.requested(LockOperationRequest, 2)
            await wait_all_tasks_blocked()

    assert (server.operations, server.holders, server.strays) == ([_ACQUIRE, _RELEASE], {}, [])


@pytest.mark.parametrize(
    ("result", "match"),
    [
        pytest.param(LockResult(), r"^Lock k was lost before its release$", id="without-reason"),
        pytest.param(
            LockResult(error_message="Lock does not exist or already expired"),
            r"^Lock k was lost before its release: Lock does not exist or already expired$",
            id="with-reason",
        ),
    ],
)
async def test_a_release_that_the_server_refuses_raises_lock_lost(result: LockResult, match: str) -> None:
    fake, server = connected()

    async def refusing_release(request: LockOperationRequest) -> Response:
        if request.lock_operation_enum is _RELEASE:
            return LockOperationResponse(result=False, lock_result=result)
        return await server.operate(request)

    fake.answer(LockOperationRequest, refusing_release)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with pytest.raises(LockLostError, match=match):
                async with locks.lock("k", ttl=30.0):
                    pass
            await wait_all_tasks_blocked()

    assert _operations(fake) == [_ACQUIRE, _RELEASE]


@pytest.mark.parametrize(
    "failure",
    # An error of the server, such as a Raft write that timed out, is as transient as no answer.
    [UnavailableError("no answer"), ServerError("boom", code=500)],
    ids=["unanswered", "server-error"],
)
async def test_a_release_that_fails_is_retried_in_the_background_on_its_session(failure: NacosError) -> None:
    fake, server = connected()
    failures = [failure]

    async def flaky(request: LockOperationRequest) -> Response | NacosError:
        if request.lock_operation_enum is _RELEASE and failures:
            return failures.pop()
        return await server.operate(request)

    fake.answer(LockOperationRequest, flaky)

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            async with locks.lock("k", ttl=30.0):
                pass
            await fake.requested(LockOperationRequest, 3)
            await wait_all_tasks_blocked()

    assert (_operations(fake), server.holders, _sessions(fake)) == (
        [_ACQUIRE, _RELEASE, _RELEASE],
        {},
        ["session-1"] * 3,
    )


async def test_a_background_release_still_pending_when_its_session_ends_is_dropped() -> None:
    fake, server = connected()
    server.releasing = anyio.Event()

    with anyio.fail_after(5):
        async with open_locks(fake) as locks:
            with suppress(LookupError):
                async with locks.lock("k", ttl=30.0):
                    raise LookupError("mine")
            await fake.requested(LockOperationRequest, 2)
            server.close_connection()
            fake.connect(abilities=ABILITIES)
            # The server answers nothing on a closed connection.
            await wait_all_tasks_blocked()
            server.releasing.set()
            await wait_all_tasks_blocked()

    # A release that went on would find the lock that the server freed with the connection held by nobody.
    assert (server.operations, server.holders, server.strays) == ([_ACQUIRE, _RELEASE], {}, [])


async def test_a_background_release_goes_on_for_the_ttl_after_the_last_renewal_sent() -> None:
    fake, server = connected()
    refused_until = 0.0

    async def renewing_without_an_answer(request: LockOperationRequest) -> Response | NacosError:
        # A renewal without an answer may have given the lock its TTL again, on the server alone.
        if request.lock_operation_enum is _RENEW:
            return UnavailableError("no answer")
        if request.lock_operation_enum is _RELEASE and time.monotonic() < refused_until:
            return ServerError("boom", code=500)
        return await server.operate(request)

    fake.answer(LockOperationRequest, renewing_without_an_answer)

    with anyio.fail_after(5):
        async with open_locks(fake, renew_every=0.01) as locks:
            lease = await locks.acquire("k", ttl=1.0)
            # Until after the TTL of the acquisition ran out, and before that of the last renewal does.
            refused_until = time.monotonic() + 1.2
            await anyio.sleep(0.5)
            await lease.release()
            while server.holders:
                await fake.requested(LockOperationRequest, len(fake.sent) + 1)
                await wait_all_tasks_blocked()

    assert (_operations(fake).count(_RELEASE) > 2, server.strays) == (True, [])


@pytest.mark.parametrize(
    "failure", [UnavailableError("no answer"), ServerError("boom", code=500)], ids=["unanswered", "server-error"]
)
async def test_an_undoing_that_keeps_failing_is_retried_until_its_deadline(
    failure: NacosError, caplog: pytest.LogCaptureFixture
) -> None:
    fake = FakeRpc()
    session = fake.connect(abilities=ABILITIES)
    fake.answer(LockOperationRequest, failure)

    with anyio.fail_after(5), caplog.at_level(logging.WARNING, logger="asyncnacos.lock.lease"):
        # The task group ends once the undoing gave up.
        async with fake.open(_unanswered), anyio.create_task_group() as tasks:
            Holdings(fake, session, tasks, backoff=_FAST).undo(_lock("k"), _RELEASE, time.monotonic() + 0.1)

    assert len(fake.sent) > 1
    assert "Gave up trying to release lock k; the server undoes it in time" in caplog.messages


async def test_an_undoing_that_gets_no_answer_keeps_no_other_one_waiting() -> None:
    fake = FakeRpc(timeout=10.0)
    session = fake.connect(abilities=ABILITIES)

    async def hang_on_k(request: LockOperationRequest) -> Response:
        if (request.lock_instance or LockInstance()).key == "k":
            await anyio.sleep_forever()
        return LockOperationResponse(result=True, lock_result=LockResult(success=True))

    fake.answer(LockOperationRequest, hang_on_k)
    with anyio.fail_after(5):
        async with fake.open(_unanswered), anyio.create_task_group() as tasks:
            holdings = Holdings(fake, session, tasks, backoff=_FAST)
            holdings.undo(_lock("k"), _RELEASE, time.monotonic() + 60)
            holdings.undo(_lock("j"), _RELEASE, time.monotonic() + 60)
            await fake.requested(LockOperationRequest, 2)
            tasks.cancel_scope.cancel()

    assert [(request.lock_instance or LockInstance()).key for request in fake.sent_of(LockOperationRequest)] == [
        "k",
        "j",
    ]


async def test_holdings_that_ended_undo_nothing_more() -> None:
    fake = FakeRpc()
    session = fake.connect(abilities=ABILITIES)

    with anyio.fail_after(5):
        async with fake.open(_unanswered), anyio.create_task_group() as tasks:
            holdings = Holdings(fake, session, tasks, backoff=_FAST)
            holdings.end("done")
            holdings.undo(_lock("k"), _RELEASE, time.monotonic() + 60)

    assert fake.sent == []


async def test_a_release_that_the_server_refuses_is_reported_once_and_dropped_while_the_others_go_on(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake, server = connected()

    async def refuse_a(request: LockOperationRequest) -> Response | AuthError:
        if request.lock_operation_enum is _RELEASE and (request.lock_instance or LockInstance()).key == "a":
            return AuthError("no permission", code=403)
        return await server.operate(request)

    fake.answer(LockOperationRequest, refuse_a)
    with anyio.fail_after(5), caplog.at_level(logging.WARNING, logger="asyncnacos"):
        async with open_locks(fake) as locks:
            for key in ("a", "b"):
                with suppress(LookupError):
                    async with locks.lock(key, ttl=1800.0):
                        raise LookupError(key)
            await fake.requested(LockOperationRequest, 4)
            await wait_all_tasks_blocked()

    sent = Counter(
        (request.lock_operation_enum, (request.lock_instance or LockInstance()).key)
        for request in fake.sent_of(LockOperationRequest)
    )
    assert sent == {(_ACQUIRE, "a"): 1, (_ACQUIRE, "b"): 1, (_RELEASE, "a"): 1, (_RELEASE, "b"): 1}
    assert list(server.holders) == ["a"]
    assert [record.getMessage() for record in caplog.records] == [
        "Could not release lock a; the server undoes it in time: no permission"
    ]


_FAST = Backoff(initial=0.01, maximum=0.05)


def _lock(key: str) -> LockInstance:
    return LockInstance(key=key, expired_time=30000, lock_type="NACOS_LOCK", owner="me")


async def _unanswered(request: Request[Any]) -> Response | None:
    return None


def _operations(fake: FakeRpc) -> list[LockOperation | None]:
    return [request.lock_operation_enum for request in fake.sent_of(LockOperationRequest)]


def _sessions(fake: FakeRpc) -> list[str]:
    return [item.session for item in fake.sent]


def _owner(fake: FakeRpc) -> str | None:
    return (fake.sent_of(LockOperationRequest)[0].lock_instance or LockInstance()).owner


async def _lose_shielded(fake: FakeRpc, server: FakeLockServer) -> None:
    """Give the lock to another owner and wait, without being cancelled, until the renewal has seen it."""
    with anyio.CancelScope(shield=True):
        server.holders["k"] = "other"
        await fake.requested(LockOperationRequest, 2)
        await wait_all_tasks_blocked()


async def _hold_forever(locks: Locks, entered: anyio.Event, *, ttl: float = 30.0, renew: bool = True) -> None:
    async with locks.lock("k", ttl=ttl, renew=renew):
        entered.set()
        await anyio.sleep_forever()


async def _hold_through_loss(locks: Locks, fake: FakeRpc, server: FakeLockServer, *, raising: bool = False) -> None:
    async with locks.lock("k", ttl=30.0) as lease:
        await _lose_shielded(fake, server)
        if raising:
            raise LookupError(repr(lease))


async def _after(event: anyio.Event, action: Callable[[], object]) -> None:
    await event.wait()
    action()
