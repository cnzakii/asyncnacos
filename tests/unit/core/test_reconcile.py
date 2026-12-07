import logging
from collections.abc import Iterable, Mapping

import anyio
import pytest
from support.fake_rpc import FakeSession
from support.helpers import FAST
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core import reconcile
from asyncnacos.core.reconcile import Check, Reconciler
from asyncnacos.exceptions import ServerError, UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

pytestmark = pytest.mark.anyio

_SLOW = Backoff(initial=60, maximum=60)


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

    def of(self, key: str) -> list[int | None]:
        return [value for _, synced, value in self.calls if synced == key]


def _reconciler(
    sync: _Sync,
    wanted: Mapping[str, int],
    *,
    backoff: Backoff = FAST,
    refresh: bool = False,
    check: Check[str, int] | None = None,
) -> Reconciler[str, int]:
    return Reconciler(sync, wanted, action="sync", backoff=backoff, refresh=refresh, check=check)


async def _serving(reconciler: Reconciler[str, int], session: Session, sync: _Sync, calls: int) -> None:
    async with anyio.create_task_group() as task_group:
        task_group.start_soon(reconciler.serve, session)
        await sync.ran(calls)
        await wait_all_tasks_blocked()
        task_group.cancel_scope.cancel()


@pytest.fixture
def short_resync(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reconcile, "RESYNC", 0.05)


async def test_every_wanted_key_is_synced_at_the_start_of_each_session() -> None:
    sync = _Sync()
    reconciler = _reconciler(sync, {"a": 1, "b": 2})

    await _serving(reconciler, FakeSession("s1", {}), sync, 2)
    await _serving(reconciler, FakeSession("s2", {}), sync, 4)

    assert sorted(sync.calls) == [("s1", "a", 1), ("s1", "b", 2), ("s2", "a", 1), ("s2", "b", 2)]


async def test_a_marked_key_is_synced_with_its_wanted_value_or_none() -> None:
    sync = _Sync()
    wanted = {"a": 1}
    reconciler = _reconciler(sync, wanted)

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
        await sync.ran(1)
        wanted["a"] = 2
        reconciler.mark("a", "gone")
        await sync.ran(3)
        task_group.cancel_scope.cancel()

    assert (sync.calls[0], sorted(sync.calls[1:])) == (("s1", "a", 1), [("s1", "a", 2), ("s1", "gone", None)])


async def test_a_key_marked_while_no_session_is_served_is_synced_on_the_next_one() -> None:
    sync = _Sync()
    reconciler = _reconciler(sync, {"a": 1})
    reconciler.mark("gone")

    await _serving(reconciler, FakeSession("s1", {}), sync, 2)

    assert sorted(sync.calls) == [("s1", "a", 1), ("s1", "gone", None)]


async def test_a_key_marked_during_its_sync_is_synced_again() -> None:
    syncing, release = anyio.Event(), anyio.Event()
    values: list[int | None] = []

    async def sync(session: Session, key: str, value: int | None) -> None:
        values.append(value)
        syncing.set()
        await release.wait()

    wanted = {"a": 1}
    reconciler = Reconciler(sync, wanted, action="sync", backoff=FAST, refresh=False)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await syncing.wait()
            wanted["a"] = 2
            reconciler.mark("a")
            release.set()
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert values == [1, 2]


@pytest.mark.parametrize(
    "failure", [ServerError("refused", code=403), RuntimeError("bug")], ids=["nacos-error", "other-exception"]
)
async def test_a_failed_key_is_retried_alone_after_the_backoff_and_the_others_sync(failure: Exception) -> None:
    sync = _Sync({"b": [failure]})
    reconciler = _reconciler(sync, {"a": 1, "b": 2, "c": 3})

    await _serving(reconciler, FakeSession("s1", {}), sync, 4)

    assert (sorted(sync.calls[:3]), sync.calls[3:]) == (
        [("s1", "a", 1), ("s1", "b", 2), ("s1", "c", 3)],
        [("s1", "b", 2)],
    )


async def test_a_key_that_keeps_failing_never_holds_back_the_others_and_its_failures_name_it(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({"b": [ServerError("refused", code=403)] * 3})
    reconciler = _reconciler(sync, {"a": 1, "b": 2, "c": 3})

    with caplog.at_level(logging.DEBUG, logger="asyncnacos.utils.failure"):
        await _serving(reconciler, FakeSession("s1", {}), sync, 6)

    reports = [(record.levelno, record.getMessage().split(";")[0]) for record in caplog.records]
    assert sorted(sync.calls[:3]) == [("s1", "a", 1), ("s1", "b", 2), ("s1", "c", 3)]
    assert sync.calls[3:] == [("s1", "b", 2)] * 3
    # Only the first failure warns; the repeats are kept for debugging.
    assert reports == [
        (logging.WARNING, "Could not sync for 'b'"),
        (logging.DEBUG, "Could not sync for 'b'"),
        (logging.DEBUG, "Could not sync for 'b'"),
        (logging.INFO, "Recovered from the failures to sync for 'b'"),
    ]


async def test_a_key_marked_while_another_waits_for_its_retry_is_synced_at_once() -> None:
    sync = _Sync({"b": [ServerError("refused", code=403)]})
    wanted = {"a": 1, "b": 2}
    reconciler = _reconciler(sync, wanted, backoff=_SLOW)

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


@pytest.mark.usefixtures("short_resync")
async def test_a_key_that_keeps_failing_delays_the_resync_of_no_other() -> None:
    sync = _Sync({"b": [ServerError("refused", code=403)] * 100})
    reconciler = _reconciler(sync, {"a": 1, "b": 2}, backoff=_SLOW, refresh=True)

    await _serving(reconciler, FakeSession("s1", {}), sync, 4)

    # The failed key waits a minute for its retry, during which the other one is synced every interval.
    assert (sync.of("a"), sync.of("b")) == ([1, 1, 1], [2])


async def test_while_no_server_answers_the_next_syncs_wait_for_a_backoff_and_one_warning_names_no_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({key: [UnavailableError("down")] for key in "abc"})
    reconciler = _reconciler(sync, {"a": 1, "b": 2, "c": 3}, backoff=_SLOW)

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


async def test_every_key_is_synced_once_a_server_answers_again_and_the_recovery_is_reported_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync()

    async def down_twice(session: Session, key: str, value: int | None) -> None:
        await sync(session, key, value)
        if len(sync.calls) <= 2:
            raise UnavailableError("down")

    reconciler = Reconciler(down_twice, {"a": 1, "b": 2, "c": 3}, action="sync", backoff=FAST, refresh=False)

    with caplog.at_level(logging.INFO, logger="asyncnacos.utils.failure"):
        await _serving(reconciler, FakeSession("s1", {}), sync, 5)

    assert sorted(key for _, key, _ in sync.calls[2:]) == ["a", "b", "c"]
    assert [(record.levelname, record.getMessage().split(";")[0]) for record in caplog.records] == [
        ("WARNING", "Could not sync"),
        ("INFO", "Recovered from the failures to sync"),
    ]


async def test_a_check_narrows_the_keys_down_and_its_failure_retries_all_of_them_together() -> None:
    sync = _Sync()
    checked: list[dict[str, int | None]] = []

    async def check(session: Session, values: Mapping[str, int | None]) -> Iterable[str]:
        checked.append(dict(values))
        if len(checked) == 1:
            raise ServerError("refused", code=500)
        return ["b"]

    reconciler = _reconciler(sync, {"a": 1, "b": 2}, check=check)

    await _serving(reconciler, FakeSession("s1", {}), sync, 1)

    assert (checked, sync.calls) == ([{"a": 1, "b": 2}, {"a": 1, "b": 2}], [("s1", "b", 2)])


async def test_a_key_that_its_owner_releases_between_its_check_and_its_sync_is_not_synced() -> None:
    sync = _Sync()
    wanted = {"a": 1}
    checking, released = anyio.Event(), anyio.Event()

    async def check(session: Session, values: Mapping[str, int | None]) -> Iterable[str]:
        checking.set()
        # The owner now waits for the lock that the check holds, ahead of the sync.
        await wait_all_tasks_blocked()
        return list(values)

    async def release() -> None:
        await checking.wait()
        del wanted["a"]
        async with reconciler.changing("a"):
            released.set()

    reconciler = _reconciler(sync, wanted, check=check)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(release)
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await released.wait()
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert sync.calls == []


@pytest.mark.usefixtures("short_resync")
async def test_with_refresh_every_wanted_key_is_synced_again_after_each_interval() -> None:
    sync = _Sync()
    reconciler = _reconciler(sync, {"a": 1}, refresh=True)

    await _serving(reconciler, FakeSession("s1", {}), sync, 3)

    assert sync.calls[:3] == [("s1", "a", 1)] * 3


@pytest.mark.usefixtures("short_resync")
async def test_a_key_whose_sync_failed_is_synced_once_more_an_interval_later_and_no_other_key_is() -> None:
    sync = _Sync({"b": [ServerError("refused", code=500)]})
    reconciler = _reconciler(sync, {"a": 1, "b": 2})

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            # The start of the session, the retry of the failed key, then its sync after the interval.
            await sync.ran(4)
            # A key in doubt once more: by its second sync, two intervals have passed since the others were synced.
            with pytest.raises(LookupError):
                async with reconciler.changing("c"):
                    raise LookupError
            await sync.ran(6)
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert (sync.of("a"), sync.of("b"), sync.of("c")) == ([1], [2, 2, 2], [None, None])


@pytest.mark.usefixtures("short_resync")
@pytest.mark.parametrize("cut", ["error", "cancellation", "no-lock"])
async def test_a_change_that_did_not_end_normally_is_left_to_serve_at_once_and_an_interval_later(cut: str) -> None:
    sync = _Sync()
    reconciler = _reconciler(sync, {"a": 1})

    async def change() -> None:
        async with reconciler.changing("a"):
            if cut == "error":
                raise LookupError
            await anyio.sleep_forever()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await sync.ran(1)
            await wait_all_tasks_blocked()
            if cut == "error":
                with pytest.raises(LookupError):
                    await change()
            else:
                async with anyio.create_task_group() as changes:
                    changes.start_soon(change)
                    if cut == "no-lock":
                        changes.start_soon(change)
                    await wait_all_tasks_blocked()
                    changes.cancel_scope.cancel()
            await sync.ran(3)
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert sync.calls == [("s1", "a", 1)] * 3


@pytest.mark.usefixtures("short_resync")
async def test_with_refresh_a_key_that_its_owner_changed_is_synced_an_interval_later() -> None:
    sync = _Sync()
    wanted: dict[str, int] = {}
    reconciler = _reconciler(sync, wanted, refresh=True)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await wait_all_tasks_blocked()
            wanted["a"] = 1
            async with reconciler.changing("a"):
                during = sync.calls[:]
            await sync.ran(1)
            task_group.cancel_scope.cancel()

    assert (during, sync.calls) == ([], [("s1", "a", 1)])


async def test_a_released_key_is_forgotten_whoever_released_it() -> None:
    sync = _Sync()
    wanted = {"a": 1, "b": 2}
    reconciler = _reconciler(sync, wanted)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await sync.ran(2)
            await wait_all_tasks_blocked()
            known = (reconciler.last("a"), reconciler.last("b"))
            del wanted["a"], wanted["b"]
            reconciler.mark("a")
            async with reconciler.changing("b"):
                # A release that has to name what it releases still finds the last value here.
                releasing = reconciler.last("b")
            await sync.ran(3)
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert (known, releasing) == ((1, 2), 2)
    assert (reconciler.last("a"), reconciler.last("b")) == (None, None)
    assert sync.calls[2:] == [("s1", "a", None)]


async def test_a_key_that_stopped_being_wanted_during_its_sync_is_kept_for_the_release_that_follows() -> None:
    syncing, release = anyio.Event(), anyio.Event()

    async def sync(session: Session, key: str, value: int | None) -> None:
        syncing.set()
        await release.wait()

    wanted = {"a": 1}
    reconciler = Reconciler(sync, wanted, action="sync", backoff=FAST, refresh=False)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await syncing.wait()
            del wanted["a"]
            release.set()
            async with reconciler.changing("a"):
                releasing = reconciler.last("a")
            task_group.cancel_scope.cancel()

    assert (releasing, reconciler.last("a")) == (1, None)


async def test_a_sync_holds_the_lock_of_its_own_key_alone() -> None:
    syncing, release = anyio.Event(), anyio.Event()

    async def sync(session: Session, key: str, value: int | None) -> None:
        if key == "a":
            syncing.set()
            await release.wait()

    reconciler = Reconciler(sync, {"a": 1, "b": 2}, action="sync", backoff=FAST, refresh=False)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, FakeSession("s1", {}))
            await syncing.wait()
            with anyio.fail_after(0.5):
                async with reconciler.changing("b"):
                    pass
            release.set()
            task_group.cancel_scope.cancel()
