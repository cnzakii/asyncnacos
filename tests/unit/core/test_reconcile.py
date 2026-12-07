import logging
from collections.abc import Iterable, Mapping

import anyio
import pytest
from support.fake_rpc import FakeSession
from support.helpers import FAST
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core.reconcile import Reconciler
from asyncnacos.exceptions import ServerError, UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

pytestmark = pytest.mark.anyio


class _Sync:
    """Records each sync as `(session, key, value)`; a key of `failures` fails with its errors first, in order."""

    def __init__(self, failures: Mapping[str, list[Exception]] | None = None) -> None:
        self.calls: list[tuple[str, str, int | None]] = []
        self._failures = {key: list(errors) for key, errors in (failures or {}).items()}
        self._count = Latest(0)

    async def __call__(self, session: Session, key: str, value: int | None) -> None:
        self.calls.append((session.id, key, value))
        self._count.publish(len(self.calls))
        if self._failures.get(key):
            raise self._failures[key].pop(0)

    async def ran(self, count: int) -> None:
        with anyio.fail_after(5):
            async for seen in self._count:
                if seen >= count:
                    return


async def _serving(reconciler: Reconciler[str, int], session: Session, sync: _Sync, calls: int) -> None:
    async with anyio.create_task_group() as task_group:
        task_group.start_soon(reconciler.serve, session)
        await sync.ran(calls)
        await wait_all_tasks_blocked()
        task_group.cancel_scope.cancel()


async def test_every_wanted_key_is_synced_at_the_start_of_each_session() -> None:
    sync = _Sync()
    reconciler = Reconciler(sync, {"a": 1, "b": 2}, action="sync", backoff=FAST)

    await _serving(reconciler, FakeSession("s1", {}), sync, 2)
    await _serving(reconciler, FakeSession("s2", {}), sync, 4)

    assert sorted(sync.calls) == [("s1", "a", 1), ("s1", "b", 2), ("s2", "a", 1), ("s2", "b", 2)]


async def test_a_marked_key_is_synced_with_its_wanted_value_or_none() -> None:
    sync = _Sync()
    wanted = {"a": 1}
    reconciler = Reconciler(sync, wanted, action="sync", backoff=FAST)

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
        await sync.ran(1)
        wanted["a"] = 2
        reconciler.mark("a", "gone")
        await sync.ran(3)
        task_group.cancel_scope.cancel()

    assert (sync.calls[0], sorted(sync.calls[1:])) == (("s1", "a", 1), [("s1", "a", 2), ("s1", "gone", None)])


async def test_marks_left_from_an_earlier_session_are_dropped() -> None:
    sync = _Sync()
    reconciler = Reconciler(sync, {"a": 1}, action="sync", backoff=FAST)
    reconciler.mark("gone")

    await _serving(reconciler, FakeSession("s1", {}), sync, 1)

    assert sync.calls == [("s1", "a", 1)]


@pytest.mark.parametrize(
    "failure", [ServerError("refused", code=403), RuntimeError("bug")], ids=["nacos-error", "other-exception"]
)
async def test_a_failed_key_is_retried_alone_after_the_backoff_and_the_others_sync(failure: Exception) -> None:
    sync = _Sync({"b": [failure]})
    reconciler = Reconciler(sync, {"a": 1, "b": 2, "c": 3}, action="sync", backoff=FAST)

    await _serving(reconciler, FakeSession("s1", {}), sync, 4)

    assert (sorted(sync.calls[:3]), sync.calls[3:]) == (
        [("s1", "a", 1), ("s1", "b", 2), ("s1", "c", 3)],
        [("s1", "b", 2)],
    )


async def test_a_key_that_keeps_failing_never_holds_back_the_others_and_its_failures_name_it(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({"b": [ServerError("refused", code=403)] * 3})
    reconciler = Reconciler(sync, {"a": 1, "b": 2, "c": 3}, action="sync", backoff=FAST)

    with caplog.at_level(logging.DEBUG, logger="asyncnacos.utils.failure"):
        await _serving(reconciler, FakeSession("s1", {}), sync, 6)

    reports = [(record.levelno, record.getMessage().split(";")[0]) for record in caplog.records]
    assert sorted(sync.calls[:3]) == [("s1", "a", 1), ("s1", "b", 2), ("s1", "c", 3)]
    assert sync.calls[3:] == [("s1", "b", 2)] * 3
    # Only the first failure warns; the repeats are kept for debugging.
    assert (
        reports[:3] == [(logging.WARNING, "Could not sync for 'b'")] + [(logging.DEBUG, "Could not sync for 'b'")] * 2
    )


async def test_a_key_marked_while_another_waits_for_its_retry_is_synced_at_once() -> None:
    sync = _Sync({"b": [ServerError("refused", code=403)]})
    wanted = {"a": 1, "b": 2}
    reconciler = Reconciler(sync, wanted, action="sync", backoff=Backoff(initial=60, maximum=60))

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await sync.ran(2)
            await wait_all_tasks_blocked()
            wanted["c"] = 3
            reconciler.mark("c")
            await sync.ran(3)
            task_group.cancel_scope.cancel()

    assert sync.calls[2:] == [("s1", "c", 3)]


async def test_the_keys_that_unavailable_left_are_retried_together_and_the_recovery_is_reported_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync()
    rounds: list[list[str]] = []

    async def check(session: Session, values: Mapping[str, int | None]) -> Iterable[str]:
        rounds.append(sorted(values))
        return list(values)

    async def down_twice(session: Session, key: str, value: int | None) -> None:
        await sync(session, key, value)
        if len(sync.calls) <= 2:
            raise UnavailableError("down")

    reconciler = Reconciler(down_twice, {"a": 1, "b": 2, "c": 3}, action="sync", backoff=FAST, check=check)

    with caplog.at_level(logging.INFO, logger="asyncnacos.utils.failure"):
        await _serving(reconciler, FakeSession("s1", {}), sync, 5)

    assert (rounds, sorted(key for _, key, _ in sync.calls[2:])) == ([["a", "b", "c"]] * 3, ["a", "b", "c"])
    assert [(record.levelname, record.getMessage().split(";")[0]) for record in caplog.records] == [
        ("WARNING", "Could not sync"),
        ("INFO", "Recovered from the failures to sync"),
    ]


async def test_unavailable_ends_the_round_and_leaves_every_key_not_yet_synced_to_the_retry(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({key: [UnavailableError("down")] for key in "abc"})
    reconciler = Reconciler(sync, {"a": 1, "b": 2, "c": 3}, action="sync", backoff=Backoff(initial=60, maximum=60))

    with caplog.at_level(logging.WARNING):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await sync.ran(1)
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert (len(sync.calls), [record.getMessage().split(";")[0] for record in caplog.records]) == (
        1,
        ["Could not sync"],
    )


async def test_a_check_narrows_each_round_down_and_its_failure_retries_the_whole_round() -> None:
    sync = _Sync()
    checked: list[dict[str, int | None]] = []

    async def check(session: Session, values: Mapping[str, int | None]) -> Iterable[str]:
        checked.append(dict(values))
        if len(checked) == 1:
            raise ServerError("refused", code=500)
        return ["b"]

    reconciler = Reconciler(sync, {"a": 1, "b": 2}, action="sync", backoff=FAST, check=check)

    await _serving(reconciler, FakeSession("s1", {}), sync, 1)

    assert (checked, sync.calls) == ([{"a": 1, "b": 2}, {"a": 1, "b": 2}], [("s1", "b", 2)])


async def test_every_wanted_key_is_synced_again_after_the_resync_interval() -> None:
    sync = _Sync()
    reconciler = Reconciler(sync, {"a": 1}, action="sync", backoff=FAST, resync=0.05)

    await _serving(reconciler, FakeSession("s1", {}), sync, 3)

    assert sync.calls[:3] == [("s1", "a", 1)] * 3


async def test_a_sync_holds_the_lock_of_its_own_key_alone() -> None:
    syncing, release = anyio.Event(), anyio.Event()

    async def sync(session: Session, key: str, value: int | None) -> None:
        if key == "a":
            syncing.set()
            await release.wait()

    reconciler = Reconciler(sync, {"a": 1, "b": 2}, action="sync", backoff=FAST)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await syncing.wait()
            with anyio.fail_after(0.5):
                async with reconciler.locked("b"):
                    pass
            release.set()
            task_group.cancel_scope.cancel()
