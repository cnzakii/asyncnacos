import anyio
import pytest
from support.fake_rpc import FakeSession
from support.helpers import FAST
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core.shared import EntryFailed, SharedEntries
from asyncnacos.exceptions import ServerError, UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.latest import Latest

pytestmark = pytest.mark.anyio


class _Lifecycle:
    """Records what a SharedEntries asks of it; `opening`, `closing` and `syncing` hold the calls while not set.

    A call raises the error set for it; `sync_error` fails the syncs of entries alone, not their releases.
    """

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.opening = anyio.Event()
        self.opening.set()
        self.closing = anyio.Event()
        self.closing.set()
        self.syncing = anyio.Event()
        self.syncing.set()
        self.open_error: Exception | None = None
        self.close_error: Exception | None = None
        self.sync_error: Exception | None = None
        self._count = Latest(0)

    def create(self, key: str) -> list[str]:
        return [key]

    async def open(self, key: str, value: list[str]) -> None:
        self._record(f"open {key}")
        await self.opening.wait()
        if self.open_error is not None:
            raise self.open_error

    async def close(self, key: str, value: list[str]) -> None:
        self._record(f"close {key}")
        await self.closing.wait()
        if self.close_error is not None:
            raise self.close_error

    async def sync(self, session: Session, key: str, value: list[str] | None) -> None:
        self._record(f"sync {key} {value}")
        await self.syncing.wait()
        if value is not None and self.sync_error is not None:
            raise self.sync_error

    async def called(self, count: int) -> None:
        with anyio.fail_after(5):
            async for seen in self._count:
                if seen >= count:
                    return

    def _record(self, call: str) -> None:
        self.calls.append(call)
        self._count.publish(len(self.calls))


def _shared(lifecycle: _Lifecycle, *, timeout: float = 1.0) -> SharedEntries[str, list[str]]:
    return SharedEntries(lifecycle, action="sync", backoff=FAST, resync=None, timeout=timeout)


async def test_joins_of_a_key_share_one_open_and_the_last_normal_leave_closes_it() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)

    with anyio.fail_after(5):
        async with shared.join("k") as first, shared.join("k") as second:
            during = (dict(shared), lifecycle.calls[:])
        after = dict(shared)

    assert first is second
    assert during == ({"k": ["k"]}, ["open k"])
    assert (after, lifecycle.calls) == ({}, ["open k", "close k"])


async def test_the_entry_is_in_the_mapping_before_its_open_returns() -> None:
    lifecycle = _Lifecycle()
    lifecycle.opening = anyio.Event()
    shared = _shared(lifecycle)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(_hold, shared, "k")
            await lifecycle.called(1)
            during = dict(shared)
            lifecycle.opening.set()
            task_group.cancel_scope.cancel()

    assert during == {"k": ["k"]}


async def test_a_failed_open_fails_every_waiting_join_and_the_next_join_opens_again() -> None:
    lifecycle = _Lifecycle()
    lifecycle.opening = anyio.Event()
    lifecycle.open_error = ServerError("refused", code=50310)
    shared = _shared(lifecycle)
    failures: list[Exception] = []

    async def join() -> None:
        try:
            async with shared.join("k"):
                pass
        except ServerError as exc:
            failures.append(exc)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(join)
            await lifecycle.called(1)
            task_group.start_soon(join)
            await wait_all_tasks_blocked()
            lifecycle.opening.set()
        error, lifecycle.open_error = lifecycle.open_error, None
        async with shared.join("k"):
            pass

    assert failures == [error, error]
    assert lifecycle.calls == ["open k", "open k", "close k"]


async def test_a_cancelled_last_leave_leaves_the_release_to_the_reconciler() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(shared.serve, FakeSession("s1", {}))
            await wait_all_tasks_blocked()
            with anyio.CancelScope() as scope:
                async with shared.join("k"):
                    scope.cancel()
                    await anyio.sleep_forever()
            await lifecycle.called(2)
            task_group.cancel_scope.cancel()

    assert lifecycle.calls == ["open k", "sync k None"]


@pytest.mark.parametrize("failure", [UnavailableError("down"), None], ids=["error", "timeout"])
async def test_a_close_that_fails_is_retried_by_the_reconciler_without_raising(failure: Exception | None) -> None:
    lifecycle = _Lifecycle()
    lifecycle.close_error = failure
    if failure is None:
        lifecycle.closing = anyio.Event()
    shared = _shared(lifecycle, timeout=0.05)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(shared.serve, FakeSession("s1", {}))
            await wait_all_tasks_blocked()
            async with shared.join("k"):
                pass
            await lifecycle.called(3)
            task_group.cancel_scope.cancel()

    assert lifecycle.calls == ["open k", "close k", "sync k None"]


async def test_a_join_during_a_close_opens_after_the_close() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)
    leave = anyio.Event()

    async def leave_when_told() -> None:
        async with shared.join("k"):
            await leave.wait()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(leave_when_told)
            await lifecycle.called(1)
            lifecycle.closing = anyio.Event()
            leave.set()
            await lifecycle.called(2)
            task_group.start_soon(_hold, shared, "k")
            await wait_all_tasks_blocked()
            during = lifecycle.calls[:]
            lifecycle.closing.set()
            await lifecycle.called(3)
            task_group.cancel_scope.cancel()

    assert during == ["open k", "close k"]
    assert lifecycle.calls == ["open k", "close k", "open k"]


async def _hold(shared: SharedEntries[str, list[str]], key: str) -> None:
    async with shared.join(key):
        await anyio.sleep_forever()


async def test_a_join_cancelled_while_it_waits_for_the_opening_leaves_the_entry_to_the_others() -> None:
    lifecycle = _Lifecycle()
    lifecycle.opening = anyio.Event()
    shared = _shared(lifecycle)

    async def join() -> None:
        async with shared.join("k"):
            pass

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(join)
            await lifecycle.called(1)
            async with anyio.create_task_group() as waiting:
                waiting.start_soon(join)
                await wait_all_tasks_blocked()
                waiting.cancel_scope.cancel()
            lifecycle.opening.set()

    assert (lifecycle.calls, dict(shared)) == (["open k", "close k"], {})


async def test_a_join_left_by_an_exception_while_another_holds_the_entry_keeps_it_open() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)

    with anyio.fail_after(5):
        async with shared.join("k"):
            with pytest.raises(LookupError):
                async with shared.join("k"):
                    raise LookupError
            still_held = dict(shared)

    assert (still_held, lifecycle.calls) == ({"k": ["k"]}, ["open k", "close k"])


async def test_a_join_cancelled_as_the_opening_ends_is_the_last_to_leave_and_leaves_the_release_to_the_reconciler() -> (
    None
):
    lifecycle = _Lifecycle()
    lifecycle.opening = anyio.Event()
    shared = _shared(lifecycle)

    async def join() -> None:
        async with shared.join("k"):
            pass

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(join)
            await lifecycle.called(1)
            async with anyio.create_task_group() as waiting:
                waiting.start_soon(join)
                await wait_all_tasks_blocked()
                # The opener opens and leaves before the waiting join runs again, which then takes the cancellation.
                lifecycle.opening.set()
                waiting.cancel_scope.cancel()

    assert (lifecycle.calls, dict(shared)) == (["open k"], {})


async def test_a_join_whose_opener_was_cancelled_opens_the_entry_again() -> None:
    lifecycle = _Lifecycle()
    lifecycle.opening = anyio.Event()
    shared = _shared(lifecycle)
    held = anyio.Event()

    async def join() -> None:
        async with shared.join("k"):
            held.set()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            async with anyio.create_task_group() as opening:
                opening.start_soon(join)
                await lifecycle.called(1)
                task_group.start_soon(join)
                await wait_all_tasks_blocked()
                opening.cancel_scope.cancel()
            await lifecycle.called(2)
            lifecycle.opening.set()
            await held.wait()

    assert lifecycle.calls == ["open k", "open k", "close k"]


async def test_an_entry_that_a_sync_fails_ends_and_the_next_join_opens_a_new_one() -> None:
    lifecycle = _Lifecycle()
    lifecycle.sync_error = EntryFailed()
    shared = _shared(lifecycle)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            async with shared.join("k") as old:
                task_group.start_soon(shared.serve, FakeSession("s1", {}))
                await lifecycle.called(3)
                await wait_all_tasks_blocked()
                ended = dict(shared)
                lifecycle.sync_error = None
                async with shared.join("k") as new:
                    during = dict(shared)
                closed = lifecycle.calls[:]
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert old is not new
    assert (ended, during) == ({}, {"k": ["k"]})
    # The users of the ended entry leave it without effect.
    assert closed == lifecycle.calls == ["open k", "sync k ['k']", "sync k None", "open k", "close k"]


async def test_an_entry_that_fails_as_its_last_user_leaves_is_released_once() -> None:
    lifecycle = _Lifecycle()
    lifecycle.syncing = anyio.Event()
    lifecycle.sync_error = EntryFailed()
    shared = _shared(lifecycle)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            with anyio.CancelScope() as scope:
                async with shared.join("k"):
                    task_group.start_soon(shared.serve, FakeSession("s1", {}))
                    await lifecycle.called(2)
                    scope.cancel()
                    await anyio.sleep_forever()
            lifecycle.syncing.set()
            await lifecycle.called(3)
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert lifecycle.calls == ["open k", "sync k ['k']", "sync k None"]
