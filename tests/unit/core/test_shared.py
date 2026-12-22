import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager

import anyio
import pytest
from support.fake_rpc import FakeSession
from support.helpers import FAST
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core.shared import SharedEntries
from asyncnacos.exceptions import ServerError, UnansweredError, UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.latest import Latest

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]


class _Lifecycle:
    """Records what a SharedEntries asks of it; `opening` and `syncing` hold the calls while not set.

    An opening awaits the sync of its entry unless `local` is set, as an entry that has local data does. A sync of
    an entry raises `sync_error`, and a release `release_error`.
    """

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.opening = anyio.Event()
        self.opening.set()
        self.syncing = anyio.Event()
        self.syncing.set()
        self.local = False
        self.sync_error: Exception | None = None
        self.release_error: Exception | None = None
        self._count = Latest(0)

    def create(self, key: str) -> list[str]:
        return [key]

    async def open(self, key: str, value: list[str], settled: Callable[[], Awaitable[None]]) -> None:
        self._record(f"open {key}")
        await self.opening.wait()
        if not self.local:
            await settled()

    async def sync(self, session: Session, key: str, value: list[str] | None) -> None:
        self._record(f"sync {key} {value}")
        await self.syncing.wait()
        error = self.release_error if value is None else self.sync_error
        if error is not None:
            raise error

    async def called(self, count: int) -> None:
        with anyio.fail_after(5):
            async for seen in self._count:
                if seen >= count:
                    return

    def _record(self, call: str) -> None:
        self.calls.append(call)
        self._count.publish(len(self.calls))


def _shared(lifecycle: _Lifecycle, *, timeout: float = 1.0) -> SharedEntries[str, list[str]]:
    return SharedEntries(lifecycle, action="sync", release="release", backoff=FAST, timeout=timeout)


@asynccontextmanager
async def _served(shared: SharedEntries[str, list[str]]) -> AsyncGenerator[None]:
    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(shared.serve, FakeSession("s1", {}))
            await wait_all_tasks_blocked()
            yield
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()


async def _hold(shared: SharedEntries[str, list[str]], key: str) -> None:
    async with shared.join(key):
        await anyio.sleep_forever()


async def test_joins_of_a_key_share_one_entry_which_the_session_holds_until_the_last_normal_leave() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)

    async with _served(shared):
        async with shared.join("k") as first, shared.join("k") as second:
            during = (dict(shared), lifecycle.calls[:])
        # The leave waited for the release.
        after = (dict(shared), lifecycle.calls[:])

    assert first is second
    assert during == ({"k": ["k"]}, ["open k", "sync k ['k']"])
    assert after == ({}, ["open k", "sync k ['k']", "sync k None"])


async def test_with_an_interval_an_entry_is_synced_again_after_each_of_it() -> None:
    lifecycle = _Lifecycle()
    shared = SharedEntries(lifecycle, action="sync", release="release", backoff=FAST, timeout=1.0, interval=1.0)

    async with _served(shared), shared.join("k"):
        await anyio.sleep(2.5)
        during = lifecycle.calls[:]

    assert during == ["open k", "sync k ['k']", "sync k ['k']", "sync k ['k']"]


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


async def test_an_opening_that_does_not_await_the_server_leaves_the_sync_to_the_reconciler() -> None:
    lifecycle = _Lifecycle()
    lifecycle.local = True
    shared = _shared(lifecycle)

    with anyio.fail_after(5):
        async with shared.join("k"):
            before = lifecycle.calls[:]
            async with _served(shared):
                pass

    assert (before, lifecycle.calls) == (["open k"], ["open k", "sync k ['k']"])


async def test_an_opening_that_the_server_refuses_fails_every_waiting_join_and_the_next_join_opens_again() -> None:
    lifecycle = _Lifecycle()
    lifecycle.syncing = anyio.Event()
    lifecycle.sync_error = ServerError("refused", code=50310)
    shared = _shared(lifecycle)
    failures: list[Exception] = []

    async def join() -> None:
        try:
            async with shared.join("k"):
                pass
        except ServerError as exc:
            failures.append(exc)

    async with _served(shared):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(join)
            await lifecycle.called(2)
            task_group.start_soon(join)
            await wait_all_tasks_blocked()
            lifecycle.syncing.set()
        error, lifecycle.sync_error = lifecycle.sync_error, None
        # The session releases what the refused request may have left.
        await wait_all_tasks_blocked()
        refused = (dict(shared), lifecycle.calls[:])
        async with shared.join("k"):
            pass

    assert (failures, refused) == ([error, error], ({}, ["open k", "sync k ['k']", "sync k None"]))
    assert lifecycle.calls[3:] == ["open k", "sync k ['k']", "sync k None"]


async def test_an_opening_that_no_server_answers_in_time_raises_unavailable_and_is_released_in_the_background() -> None:
    lifecycle = _Lifecycle()
    lifecycle.syncing = anyio.Event()
    shared = _shared(lifecycle, timeout=0.05)

    async with _served(shared):
        with pytest.raises(UnavailableError, match=r"No server answered within 0\.05 s"):
            async with shared.join("k"):
                pass
        lifecycle.syncing.set()
        await lifecycle.called(3)

    assert (dict(shared), lifecycle.calls) == ({}, ["open k", "sync k ['k']", "sync k None"])


async def test_a_cancelled_last_leave_leaves_the_release_to_the_reconciler() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)

    async with _served(shared):
        with anyio.CancelScope() as scope:
            async with shared.join("k"):
                lifecycle.syncing = anyio.Event()
                scope.cancel()
                await anyio.sleep_forever()
        left = lifecycle.calls[:]
        lifecycle.syncing.set()
        await lifecycle.called(3)

    assert (left, lifecycle.calls) == (["open k", "sync k ['k']"], ["open k", "sync k ['k']", "sync k None"])


@pytest.mark.parametrize("failure", [UnansweredError("cut"), ServerError("refused"), None])
async def test_a_release_that_fails_is_retried_by_the_reconciler_and_the_leave_warns_without_raising(
    failure: Exception | None, caplog: pytest.LogCaptureFixture
) -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle, timeout=0.05)

    with caplog.at_level(logging.WARNING, logger="asyncnacos.core.shared"):
        async with _served(shared):
            async with shared.join("k"):
                lifecycle.release_error = failure
                if failure is None:
                    lifecycle.syncing = anyio.Event()
            left = lifecycle.calls[:]
            lifecycle.release_error = None
            lifecycle.syncing.set()
            await lifecycle.called(3 if failure is None else 4)

    assert left[:3] == ["open k", "sync k ['k']", "sync k None"]
    assert set(lifecycle.calls[2:]) == {"sync k None"}
    assert [
        record.getMessage().split(":")[0] for record in caplog.records if record.name == "asyncnacos.core.shared"
    ] == ["Could not release 'k' on the server; retrying in the background"]


async def test_a_join_during_a_release_is_sent_after_it() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)
    leave = anyio.Event()

    async def leave_when_told() -> None:
        async with shared.join("k"):
            await leave.wait()

    async with _served(shared), anyio.create_task_group() as task_group:
        task_group.start_soon(leave_when_told)
        await lifecycle.called(2)
        await wait_all_tasks_blocked()
        lifecycle.syncing = anyio.Event()
        leave.set()
        await lifecycle.called(3)
        task_group.start_soon(_hold, shared, "k")
        await wait_all_tasks_blocked()
        during = lifecycle.calls[:]
        lifecycle.syncing.set()
        await lifecycle.called(5)
        await wait_all_tasks_blocked()
        after = lifecycle.calls[:]
        task_group.cancel_scope.cancel()

    assert during == ["open k", "sync k ['k']", "sync k None", "open k"]
    assert after[4:] == ["sync k ['k']"]


async def test_a_join_cancelled_while_it_waits_for_the_opening_leaves_the_entry_to_the_others() -> None:
    lifecycle = _Lifecycle()
    lifecycle.opening = anyio.Event()
    shared = _shared(lifecycle)

    async def join() -> None:
        async with shared.join("k"):
            pass

    async with _served(shared), anyio.create_task_group() as task_group:
        task_group.start_soon(join)
        await lifecycle.called(1)
        async with anyio.create_task_group() as waiting:
            waiting.start_soon(join)
            await wait_all_tasks_blocked()
            waiting.cancel_scope.cancel()
        lifecycle.opening.set()

    assert (lifecycle.calls, dict(shared)) == (["open k", "sync k ['k']", "sync k None"], {})


async def test_a_join_left_by_an_exception_while_another_holds_the_entry_keeps_it() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)

    async with _served(shared), shared.join("k"):
        with pytest.raises(LookupError):
            async with shared.join("k"):
                raise LookupError
        await wait_all_tasks_blocked()
        still_held = (dict(shared), lifecycle.calls[:])

    assert still_held == ({"k": ["k"]}, ["open k", "sync k ['k']"])
    assert lifecycle.calls[2:] == ["sync k None"]


async def test_a_join_cancelled_as_the_opening_ends_is_the_last_to_leave_and_leaves_the_release_to_the_reconciler() -> (
    None
):
    lifecycle = _Lifecycle()
    lifecycle.local = True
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
    lifecycle.local = True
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

    assert lifecycle.calls == ["open k", "open k"]


async def test_an_ended_entry_leaves_the_mapping_is_released_and_the_next_join_opens_a_new_one() -> None:
    lifecycle = _Lifecycle()
    shared = _shared(lifecycle)

    async with _served(shared):
        async with shared.join("k") as old:
            shared.end("k", old, LookupError())
            await wait_all_tasks_blocked()
            ended = (dict(shared), lifecycle.calls[:])
            async with shared.join("k") as new:
                during = dict(shared)
            closed = lifecycle.calls[:]
        await wait_all_tasks_blocked()

    assert old is not new
    assert (ended, during) == (({}, ["open k", "sync k ['k']", "sync k None"]), {"k": ["k"]})
    # The users of the ended entry leave it without effect.
    assert closed[3:] == lifecycle.calls[3:] == ["open k", "sync k ['k']", "sync k None"]


async def test_ending_an_entry_of_another_value_or_of_no_entry_changes_nothing() -> None:
    lifecycle = _Lifecycle()
    lifecycle.local = True
    shared = _shared(lifecycle)

    async with shared.join("k"):
        shared.end("k", ["k"], LookupError())
        shared.end("other", ["other"], LookupError())
        during = dict(shared)

    assert during == {"k": ["k"]}


async def test_an_entry_that_ends_while_it_opens_fails_its_opening_alone_and_never_the_entry_that_follows_it() -> None:
    """The entries are told apart by what they are, not by their key: an opening that fails removes its own entry."""
    lifecycle = _Lifecycle()
    lifecycle.opening = anyio.Event()
    failures: list[Exception] = []
    refused = ServerError("the session cannot hold it", code=50310)
    synced: list[list[str]] = []

    async def refuse_the_first(session: Session, key: str, value: list[str] | None) -> None:
        if value is not None:
            synced.append(value)
            if len(synced) == 1:
                # As a sync does that finds that the session cannot hold the entry.
                shared.end(key, value, refused)
                raise refused

    async def join() -> None:
        try:
            async with shared.join("k"):
                await anyio.sleep_forever()
        except ServerError as exc:
            failures.append(exc)

    lifecycle.sync = refuse_the_first
    shared = _shared(lifecycle)
    async with _served(shared), anyio.create_task_group() as task_group:
        task_group.start_soon(join)
        await lifecycle.called(1)
        # The sync of the opening entry runs, and ends it, before its opening awaits it.
        await wait_all_tasks_blocked()
        ended = dict(shared)
        task_group.start_soon(join)
        await lifecycle.called(2)
        second = shared["k"]
        lifecycle.opening.set()
        await wait_all_tasks_blocked()
        after = dict(shared)
        task_group.cancel_scope.cancel()

    assert (ended, len(synced), synced[0] is not second) == ({}, 2, True)
    # The first opening failed, found its entry gone and the second entry in its place, and left that one alone.
    assert (failures, after) == ([refused], {"k": second})
    assert after["k"] is second
