import logging
from collections.abc import AsyncGenerator, Iterable, Mapping
from contextlib import asynccontextmanager

import anyio
import pytest
from support.fake_rpc import FakeSession
from support.helpers import FAST
from support.stateful import stall
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core import reconcile
from asyncnacos.core.reconcile import Check, Reconciler
from asyncnacos.exceptions import ServerError, UnansweredError, UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_SLOW = Backoff(initial=60, maximum=60)
_REFUSED = ServerError("refused", code=400)


class _Sync:
    """Records each sync as `(session, key, value)`; a key of `failures` fails with its errors first, in order.

    A key of `held` waits for its event before it answers.
    """

    def __init__(self, failures: Mapping[str, list[Exception]] | None = None) -> None:
        self.calls: list[tuple[str, str, int | None]] = []
        self.held: dict[str, anyio.Event] = {}
        self._failures = {key: list(errors) for key, errors in (failures or {}).items()}
        self._count = Latest(0)

    async def __call__(self, session: Session, key: str, value: int | None) -> None:
        self.calls.append((session.id, key, value))
        self._count.publish(len(self.calls))
        if key in self.held:
            await self.held[key].wait()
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
    interval: float | None = None,
    check: Check[str, int] | None = None,
) -> Reconciler[str, int]:
    return Reconciler(
        sync, wanted, action="sync", release="release", backoff=backoff, refresh=refresh, interval=interval, check=check
    )


async def _serving(reconciler: Reconciler[str, int], session: Session, sync: _Sync, calls: int) -> None:
    async with _served(reconciler, session):
        await sync.ran(calls)
        await wait_all_tasks_blocked()


@asynccontextmanager
async def _served(reconciler: Reconciler[str, int], session: Session | None = None) -> AsyncGenerator[None]:
    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(reconciler.serve, session or FakeSession("s1", {}))
            await wait_all_tasks_blocked()
            yield
            task_group.cancel_scope.cancel()


@pytest.fixture
def short_resync(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reconcile, "RESYNC", 0.05)


def _reports(caplog: pytest.LogCaptureFixture) -> list[tuple[int, str]]:
    return [(record.levelno, record.getMessage().split(";")[0].split(":")[0]) for record in caplog.records]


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

    async with _served(reconciler):
        await sync.ran(1)
        wanted["a"] = 2
        reconciler.mark("a", "gone")
        await sync.ran(3)

    assert (sync.calls[0], sorted(sync.calls[1:])) == (("s1", "a", 1), [("s1", "a", 2), ("s1", "gone", None)])


async def test_without_a_session_a_marked_key_waits_for_the_next_one_unless_it_is_not_wanted() -> None:
    sync = _Sync()
    reconciler = _reconciler(sync, {"a": 1})
    reconciler.mark("a", "gone")
    # The server holds nothing of a key that no session was sent, so it is settled already.
    await reconciler.settled("gone")

    await _serving(reconciler, FakeSession("s1", {}), sync, 1)

    assert sync.calls == [("s1", "a", 1)]


async def test_a_key_marked_during_its_sync_is_synced_again_with_one_request_on_its_way_at_most() -> None:
    sync = _Sync()
    sync.held["a"] = anyio.Event()
    wanted = {"a": 1}
    reconciler = _reconciler(sync, wanted)

    async with _served(reconciler):
        await sync.ran(1)
        wanted["a"] = 2
        reconciler.mark("a")
        await wait_all_tasks_blocked()
        during = sync.calls[:]
        sync.held.pop("a").set()
        await sync.ran(2)
        await wait_all_tasks_blocked()

    assert (during, sync.of("a")) == ([("s1", "a", 1)], [1, 2])


async def test_a_key_whose_sync_gets_no_answer_holds_back_no_other() -> None:
    sync = _Sync()
    sync.held["a"] = anyio.Event()
    wanted = {"a": 1, "b": 2}
    reconciler = _reconciler(sync, wanted)

    async with _served(reconciler):
        await sync.ran(2)
        wanted["c"] = 3
        reconciler.mark("c")
        with anyio.fail_after(1):
            await reconciler.settled("c")

    assert sorted(sync.calls) == [("s1", "a", 1), ("s1", "b", 2), ("s1", "c", 3)]


async def test_no_more_requests_are_on_their_way_than_the_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reconcile, "_IN_FLIGHT", 2)
    sync = _Sync()
    hold = anyio.Event()
    sync.held = dict.fromkeys("abc", hold)
    reconciler = _reconciler(sync, {"a": 1, "b": 2, "c": 3})

    async with _served(reconciler):
        await wait_all_tasks_blocked()
        during = len(sync.calls)
        hold.set()
        await sync.ran(3)

    assert during == 2


@pytest.mark.parametrize("failure", [_REFUSED, RuntimeError("bug")], ids=["nacos-error", "other-exception"])
async def test_a_refused_key_is_retried_alone_after_the_backoff_and_the_others_sync(failure: Exception) -> None:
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
    sync = _Sync({"b": [_REFUSED] * 3})
    reconciler = _reconciler(sync, {"a": 1, "b": 2, "c": 3})

    with caplog.at_level(logging.DEBUG, logger="asyncnacos.utils.failure"):
        await _serving(reconciler, FakeSession("s1", {}), sync, 6)

    assert sorted(sync.calls[:3]) == [("s1", "a", 1), ("s1", "b", 2), ("s1", "c", 3)]
    assert sync.calls[3:] == [("s1", "b", 2)] * 3
    # Only the first failure warns; the repeats are kept for debugging.
    assert _reports(caplog) == [
        (logging.WARNING, "Could not sync for 'b'"),
        (logging.DEBUG, "Could not sync for 'b'"),
        (logging.DEBUG, "Could not sync for 'b'"),
        (logging.INFO, "Recovered from the failures to sync for 'b'"),
    ]


async def test_a_key_marked_while_another_waits_for_its_retry_is_synced_at_once() -> None:
    sync = _Sync({"b": [_REFUSED]})
    wanted = {"a": 1, "b": 2}
    reconciler = _reconciler(sync, wanted, backoff=_SLOW)

    async with _served(reconciler):
        await sync.ran(2)
        await wait_all_tasks_blocked()
        wanted["c"] = 3
        reconciler.mark("c")
        await sync.ran(3)

    assert sync.calls[2:] == [("s1", "c", 3)]


@pytest.mark.usefixtures("short_resync")
async def test_a_key_that_keeps_failing_delays_the_resync_of_no_other() -> None:
    sync = _Sync({"b": [UnansweredError("no answer")] * 100})
    reconciler = _reconciler(sync, {"a": 1, "b": 2}, backoff=_SLOW, refresh=True)

    await _serving(reconciler, FakeSession("s1", {}), sync, 4)

    # The failed key waits a minute for its retry, during which the other one is synced every interval.
    assert (sync.of("a"), sync.of("b")) == ([1, 1, 1], [2])


async def test_while_no_server_answers_each_key_is_retried_with_its_backoff_and_one_warning_names_no_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({key: [UnavailableError("down")] * 2 for key in "abc"})
    reconciler = _reconciler(sync, {"a": 1, "b": 2, "c": 3})

    with caplog.at_level(logging.INFO):
        await _serving(reconciler, FakeSession("s1", {}), sync, 9)

    assert {key: sync.of(key) for key in "abc"} == {"a": [1] * 3, "b": [2] * 3, "c": [3] * 3}
    assert _reports(caplog) == [
        (logging.WARNING, "Could not sync"),
        (logging.INFO, "Recovered from the failures to sync"),
    ]


async def test_a_failure_without_an_answer_recovers_only_once_every_key_it_failed_for_was_answered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # All three keys are retried together; the first succeeds while the others still fail.
    sync = _Sync(
        {"a": [UnavailableError("down")], "b": [UnavailableError("down")] * 2, "c": [UnavailableError("down")] * 2}
    )
    reconciler = _reconciler(sync, {"a": 1, "b": 2, "c": 3}, backoff=Backoff(initial=0.04, maximum=0.04, jitter=0))

    with caplog.at_level(logging.INFO):
        await _serving(reconciler, FakeSession("s1", {}), sync, 8)

    assert [key for _, key, _ in sync.calls] == ["a", "b", "c", "a", "b", "c", "b", "c"]
    assert _reports(caplog) == [
        (logging.WARNING, "Could not sync"),
        (logging.INFO, "Recovered from the failures to sync"),
    ]


@pytest.mark.usefixtures("short_resync")
@pytest.mark.parametrize(
    ("failure", "synced"),
    [(UnansweredError("cut"), [1, 1, 1]), (UnavailableError("not sent"), [1, 1]), (_REFUSED, [1, 1, 1])],
    ids=["unanswered", "not-sent", "refused"],
)
async def test_a_key_whose_request_may_still_arrive_is_synced_once_more_an_interval_later_and_no_other_key_is(
    failure: Exception, synced: list[int]
) -> None:
    sync = _Sync({"b": [failure]})
    reconciler = _reconciler(sync, {"a": 1, "b": 1})

    async with _served(reconciler):
        # The start of the session, the retry of the failed key, then its sync after the interval.
        await sync.ran(1 + len(synced))
        await anyio.sleep(0.15)

    assert (sync.of("a"), sync.of("b")) == ([1], synced)


@pytest.mark.usefixtures("short_resync")
async def test_a_refused_release_is_given_up_with_one_warning_after_its_deadline_and_the_key_is_forgotten(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({"gone": [_REFUSED] * 1000})
    reconciler = _reconciler(sync, {})
    waited: list[float] = []

    with caplog.at_level(logging.WARNING):
        async with _served(reconciler):
            reconciler.mark("gone")
            await sync.ran(3)
            # Whoever awaits the key is told that the server keeps nothing more of it for the client.
            started = anyio.current_time()
            with pytest.raises(ServerError):
                await reconciler.settled("gone")
            await anyio.sleep(0.1)
            await reconciler.settled("gone")
            waited.append(anyio.current_time() - started)
            tried = len(sync.calls)
            await anyio.sleep(0.1)

    assert (len(sync.calls), set(sync.of("gone")), reconciler.last("gone")) == (tried, {None}, None)
    assert waited[0] < 0.15
    assert _reports(caplog) == [
        (logging.WARNING, "Could not release for 'gone'"),
        (logging.WARNING, "Could not release for 'gone', which the server keeps refusing"),
    ]


@pytest.mark.usefixtures("short_resync")
async def test_a_wanted_key_that_the_server_keeps_refusing_is_tried_again_only_every_interval_once_given_up() -> None:
    sync = _Sync({"a": [_REFUSED] * 1000})
    reconciler = _reconciler(sync, {"a": 1})

    async with _served(reconciler):
        await anyio.sleep(0.07)
        retried = len(sync.calls)
        await anyio.sleep(0.2)
        later = len(sync.calls) - retried

    # A retry every hundredth of a second for the interval, then one per interval.
    assert retried >= 3
    assert 2 <= later <= 5


@pytest.mark.usefixtures("short_resync")
async def test_a_refusal_that_follows_requests_without_an_answer_is_retried_for_the_interval_all_the_same() -> None:
    sync = _Sync({"gone": [UnavailableError("not sent"), UnansweredError("cut")] + [_REFUSED] * 1000})
    reconciler = _reconciler(sync, {})

    async with _served(reconciler):
        reconciler.mark("gone")
        # Two requests without an answer, then the first refusal, which is not given up at once: it is retried.
        await sync.ran(5)
        await anyio.sleep(0.1)
        tried = len(sync.calls)
        await anyio.sleep(0.05)

    # It was given up once the interval had passed since the first refusal.
    assert len(sync.calls) == tried


async def test_a_released_key_whose_time_ran_out_is_forgotten_and_settled_with_a_warning_if_it_failed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({"gone": [UnansweredError("no answer")] * 1000, "other": [_REFUSED] * 1000})
    reconciler = _reconciler(sync, {}, backoff=Backoff(initial=0.02, maximum=0.02, jitter=0))

    with caplog.at_level(logging.WARNING):
        async with _served(reconciler):
            # Time for several tries even on a coarse clock, as Windows has.
            reconciler.mark("gone", "other", until=anyio.current_time() + 0.3)
            await reconciler.settled("gone")
            await reconciler.settled("other")
            await wait_all_tasks_blocked()
            tried = len(sync.calls)
            await anyio.sleep(0.1)

    assert (len(sync.calls), reconciler.last("gone")) == (tried, None)
    # Each key is given up once, as its last failure says: without an answer, or refused.
    assert sorted(record.getMessage() for record in caplog.records if "retrying" not in record.getMessage()) == [
        "Could not release for 'other', which the server keeps refusing; giving up: refused",
        "Gave up trying to release for 'gone', which the server keeps no longer",
    ]


async def test_a_refused_key_whose_retry_comes_after_its_time_ran_out_is_given_up_as_refused(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({"other": [_REFUSED] * 1000})
    reconciler = _reconciler(sync, {}, backoff=Backoff(initial=0.05, maximum=0.05, jitter=0))

    with caplog.at_level(logging.WARNING):
        async with _served(reconciler):
            reconciler.mark("other", until=anyio.current_time() + 0.2)
            await sync.ran(1)
            await wait_all_tasks_blocked()
            # The loop wakes for the retry only once its time has run out, as on a busy machine.
            stall(0.25)
            await reconciler.settled("other")

    assert len(sync.calls) == 1
    assert [record.getMessage() for record in caplog.records if "retrying" not in record.getMessage()] == [
        "Could not release for 'other', which the server keeps refusing; giving up: refused",
    ]


async def test_a_released_key_that_was_never_tried_is_forgotten_quietly_when_its_time_runs_out(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync()
    sync.held["gone"] = anyio.Event()
    reconciler = _reconciler(sync, {})

    with caplog.at_level(logging.WARNING):
        async with _served(reconciler):
            reconciler.mark("gone", until=anyio.current_time() + 0.02)
            await sync.ran(1)
            await anyio.sleep(0.05)
            # The request on its way ends first.
            sync.held.pop("gone").set()
            await reconciler.settled("gone")

    assert (sync.calls, caplog.records) == ([("s1", "gone", None)], [])


async def test_every_key_is_synced_once_a_server_answers_again_and_the_recovery_is_reported_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({key: [UnansweredError("down")] for key in "abc"})
    reconciler = _reconciler(sync, {"a": 1, "b": 2, "c": 3})

    with caplog.at_level(logging.INFO, logger="asyncnacos.utils.failure"):
        await _serving(reconciler, FakeSession("s1", {}), sync, 6)

    assert sorted(key for _, key, _ in sync.calls[3:]) == ["a", "b", "c"]
    assert [(record.levelname, record.getMessage().split(";")[0]) for record in caplog.records] == [
        ("WARNING", "Could not sync"),
        ("INFO", "Recovered from the failures to sync"),
    ]


async def test_a_check_narrows_the_keys_down_and_one_that_no_server_answers_retries_all_of_them_together() -> None:
    sync = _Sync()
    checked: list[dict[str, int]] = []

    async def check(session: Session, values: Mapping[str, int]) -> Iterable[str]:
        checked.append(dict(values))
        if len(checked) == 1:
            raise UnansweredError("no answer")
        return ["b"]

    reconciler = _reconciler(sync, {"a": 1, "b": 2}, check=check)

    await _serving(reconciler, FakeSession("s1", {}), sync, 1)

    assert (checked, sync.calls) == ([{"a": 1, "b": 2}, {"a": 1, "b": 2}], [("s1", "b", 2)])


async def test_a_check_that_the_server_refuses_is_split_down_to_the_key_it_refuses_which_alone_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync()
    checked: list[list[str]] = []
    wanted = dict.fromkeys("abcdefg", 1)

    async def check(session: Session, values: Mapping[str, int]) -> Iterable[str]:
        checked.append(list(values))
        if "e" in values:
            raise _REFUSED
        return [key for key in values if key == "g"]

    reconciler = _reconciler(sync, wanted, backoff=_SLOW, check=check)

    with caplog.at_level(logging.WARNING):
        async with _served(reconciler):
            await sync.ran(1)
            await wait_all_tasks_blocked()
            # The others await nothing more, while the refused one awaits its retry.
            for key in "abcdfg":
                await reconciler.settled(key)
            with pytest.raises(UnavailableError):
                await reconciler.settled("e", 0.01)

    # Each half is checked on its own, so the keys beside the refused one are all checked well.
    assert [batch for batch in checked if "e" in batch] == [list("abcdefg"), list("defg"), list("de"), ["e"]]
    assert sorted(batch for batch in checked if "e" not in batch) == [list("abc"), ["d"], list("fg")]
    assert sync.calls == [("s1", "g", 1)]
    assert _reports(caplog) == [(logging.WARNING, "Could not sync for 'e'")]


async def test_a_key_that_its_owner_releases_during_its_check_is_released_instead_of_synced() -> None:
    sync = _Sync()
    wanted = {"a": 1}
    checking, checked = anyio.Event(), anyio.Event()

    async def check(session: Session, values: Mapping[str, int]) -> Iterable[str]:
        checking.set()
        await checked.wait()
        return list(values)

    reconciler = _reconciler(sync, wanted, check=check)

    async with _served(reconciler):
        await checking.wait()
        del wanted["a"]
        reconciler.mark("a")
        checked.set()
        await reconciler.settled("a")

    assert sync.calls == [("s1", "a", None)]


@pytest.mark.usefixtures("short_resync")
async def test_with_refresh_every_wanted_key_is_synced_again_after_each_interval() -> None:
    sync = _Sync()
    reconciler = _reconciler(sync, {"a": 1}, refresh=True)

    await _serving(reconciler, FakeSession("s1", {}), sync, 3)

    assert sync.calls[:3] == [("s1", "a", 1)] * 3


async def test_with_an_interval_a_wanted_key_is_refreshed_after_each_of_it_and_not_after_each_resync() -> None:
    sync = _Sync()
    reconciler = _reconciler(sync, {"a": 1}, refresh=True, interval=1.0)
    started = anyio.current_time()
    times: list[float] = []

    async with _served(reconciler):
        for count in (1, 2, 3):
            await sync.ran(count)
            times.append(anyio.current_time() - started)

    assert times == [0.0, 1.0, 2.0]


@pytest.mark.parametrize("failure", [UnansweredError("cut"), _REFUSED], ids=["unanswered", "refused"])
async def test_the_doubt_that_a_failure_leaves_puts_off_no_refresh_of_a_shorter_interval(failure: Exception) -> None:
    sync = _Sync({"a": [failure]})
    reconciler = _reconciler(sync, {"a": 1}, refresh=True, interval=1.0)
    started = anyio.current_time()
    times: list[float] = []

    async with _served(reconciler):
        for count in (1, 2, 3, 4):
            await sync.ran(count)
            times.append(round(anyio.current_time() - started, 2))

    # The failed sync is retried after the backoff; the refreshes follow the retry that succeeded.
    assert times == [0.0, 0.01, 1.01, 2.01]


async def test_without_refresh_an_interval_syncs_nothing_again() -> None:
    sync = _Sync()
    reconciler = _reconciler(sync, {"a": 1}, interval=1.0)

    async with _served(reconciler):
        await anyio.sleep(3.5)

    assert sync.calls == [("s1", "a", 1)]


async def test_settled_returns_once_the_server_answered_the_sync_of_the_last_mark() -> None:
    sync = _Sync()
    sync.held["a"] = anyio.Event()
    wanted = {"a": 1}
    reconciler = _reconciler(sync, wanted)
    seen: list[list[int | None]] = []

    async def change() -> None:
        wanted["a"] = 2
        reconciler.mark("a")
        await reconciler.settled("a")
        seen.append(sync.of("a"))

    async with _served(reconciler), anyio.create_task_group() as changes:
        await sync.ran(1)
        changes.start_soon(change)
        await wait_all_tasks_blocked()
        # The answer to the request that was on its way does not settle the change that followed it.
        sync.held.pop("a").set()
        await sync.ran(2)
        await wait_all_tasks_blocked()
        # A key that awaits no sync is settled at once.
        await reconciler.settled("a")

    assert seen == [[1, 2]]


async def test_settled_awaits_the_request_on_its_way_when_nothing_was_marked_since() -> None:
    sync = _Sync()
    sync.held["a"] = anyio.Event()
    reconciler = _reconciler(sync, {"a": 1})

    async with _served(reconciler), anyio.create_task_group() as waits:
        await sync.ran(1)
        waits.start_soon(reconciler.settled, "a")
        await wait_all_tasks_blocked()
        sync.held.pop("a").set()

    assert sync.calls == [("s1", "a", 1)]


async def test_settled_raises_what_the_server_refused_the_sync_with_which_the_caller_reports(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({"a": [_REFUSED]})
    wanted: dict[str, int] = {}
    reconciler = _reconciler(sync, wanted, backoff=_SLOW)

    with caplog.at_level(logging.INFO):
        async with _served(reconciler):
            wanted["a"] = 1
            reconciler.mark("a")
            with pytest.raises(ServerError) as raised:
                await reconciler.settled("a")
            # The caller gives up what the server refused, and its release is no recovery.
            del wanted["a"]
            reconciler.mark("a")
            await reconciler.settled("a")

    assert (raised.value, sync.of("a"), caplog.records) == (_REFUSED, [1, None], [])


async def test_settled_waits_through_requests_without_an_answer_and_for_a_retry() -> None:
    sync = _Sync({"a": [UnansweredError("no answer"), UnansweredError("no answer")]})
    wanted: dict[str, int] = {}
    reconciler = _reconciler(sync, wanted)

    async with _served(reconciler):
        wanted["a"] = 1
        reconciler.mark("a")
        await reconciler.settled("a")
        during = sync.of("a")

    assert during == [1, 1, 1]


@pytest.mark.usefixtures("short_resync")
async def test_a_patient_caller_waits_through_refusals_until_a_retry_succeeds_or_the_key_is_given_up(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sync = _Sync({"a": [_REFUSED] * 2, "gone": [_REFUSED] * 1000})
    wanted: dict[str, int] = {}
    reconciler = _reconciler(sync, wanted)

    with caplog.at_level(logging.WARNING):
        async with _served(reconciler):
            wanted["a"] = 1
            reconciler.mark("a", "gone")
            await reconciler.settled("a", patient=True)
            retried = sync.of("a")
            await reconciler.settled("gone", patient=True)
            tried = len(sync.of("gone"))
            await anyio.sleep(0.05)

    # The key that was given up is sent no more; the other one is synced once more an interval after its refusal.
    assert (retried, len(sync.of("gone"))) == ([1, 1, 1], tried)
    # Nobody else is told of these refusals, so the reconciler reports them.
    assert "Could not sync for 'a'" in {message for _, message in _reports(caplog)}


async def test_settled_raises_unavailable_when_no_server_answers_in_time() -> None:
    sync = _Sync()
    sync.held["a"] = anyio.Event()
    reconciler = _reconciler(sync, {"a": 1})
    reconciler.mark("a")

    with pytest.raises(UnavailableError, match=r"No server answered within 0.01 s: could not sync for 'a'") as unsent:
        await reconciler.settled("a", 0.01)
    async with _served(reconciler):
        with pytest.raises(UnavailableError, match="No server answered") as sent:
            await reconciler.settled("a", 0.01)

    # Without a session nothing was sent; a request on its way may still reach the server.
    assert (type(unsent.value), type(sent.value)) == (UnavailableError, UnansweredError)


async def test_the_end_of_a_session_settles_what_it_was_to_release_and_keeps_the_rest_for_the_next() -> None:
    sync = _Sync()
    sync.held = {"a": anyio.Event(), "gone": anyio.Event()}
    wanted = {"a": 1}
    reconciler = _reconciler(sync, wanted)
    settled: list[str] = []

    async def wait(key: str) -> None:
        await reconciler.settled(key)
        settled.append(key)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as waits:
            async with _served(reconciler):
                reconciler.mark("gone")
                await sync.ran(2)
                waits.start_soon(wait, "a")
                waits.start_soon(wait, "gone")
                await wait_all_tasks_blocked()
            await wait_all_tasks_blocked()
            # The server dropped, with the connection, what the session held.
            first = settled[:]
            sync.held.clear()
            async with _served(reconciler, FakeSession("s2", {})):
                await sync.ran(3)
                await wait_all_tasks_blocked()

    assert (first, settled, sync.calls[2:]) == (["gone"], ["gone", "a"], [("s2", "a", 1)])


async def test_a_released_key_is_forgotten_and_its_last_value_is_kept_until_then() -> None:
    lasts: list[int | None] = []
    sync = _Sync()

    async def recording(session: Session, key: str, value: int | None) -> None:
        # A release that has to name what it releases still finds the last value here.
        lasts.append(reconciler.last(key))
        await sync(session, key, value)

    wanted = {"a": 1}
    reconciler = Reconciler(recording, wanted, action="sync", release="release", backoff=FAST, refresh=False)

    async with _served(reconciler):
        await sync.ran(1)
        del wanted["a"]
        reconciler.mark("a")
        await reconciler.settled("a")

    assert (lasts, sync.calls, reconciler.last("a")) == ([1, 1], [("s1", "a", 1), ("s1", "a", None)], None)


@pytest.mark.usefixtures("short_resync")
async def test_a_released_key_whose_request_may_still_arrive_is_released_once_more_before_it_is_forgotten() -> None:
    sync = _Sync({"a": [UnansweredError("cut")]})
    wanted = {"a": 1}
    reconciler = _reconciler(sync, wanted)

    async with _served(reconciler):
        await sync.ran(1)
        del wanted["a"]
        reconciler.mark("a")
        await sync.ran(3)
        await wait_all_tasks_blocked()

    assert (sync.of("a"), reconciler.last("a")) == ([1, None, None], None)
