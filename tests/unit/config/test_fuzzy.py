from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager

import anyio
import pytest
from support.fake_rpc import FakeRpc
from support.helpers import FAST, unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.config.fuzzy import FuzzyWatches
from asyncnacos.config.models import ConfigKey, ConfigKeyEvent, ConfigPattern
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import ServerError, UnsupportedError
from asyncnacos.protocol.messages.config import (
    ConfigFuzzyWatchChangeNotifyRequest,
    ConfigFuzzyWatchContext,
    ConfigFuzzyWatchRequest,
    ConfigFuzzyWatchResponse,
    ConfigFuzzyWatchSyncRequest,
)

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_FUZZY = {"fuzzyWatch": True}
_APPS = ConfigPattern(data_id="app*", group="g")
_PATTERN = "public>>g>>app*"


@asynccontextmanager
async def _fuzzy(fake: FakeRpc) -> AsyncGenerator[FuzzyWatches]:
    async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
        watches = FuzzyWatches(rpc, namespace="", backoff=FAST, timeout=1.0)
        task_group.start_soon(each_session, rpc, watches.serve)
        await wait_all_tasks_blocked()
        yield watches
        watches.close()
        task_group.cancel_scope.cancel()


def _sync(*keys: tuple[str, str], sync_type: str = "FUZZY_WATCH_INIT_NOTIFY") -> ConfigFuzzyWatchSyncRequest:
    contexts = [ConfigFuzzyWatchContext(group_key=key, changed_type=kind) for key, kind in keys]
    return ConfigFuzzyWatchSyncRequest(group_key_pattern=_PATTERN, contexts=contexts, sync_type=sync_type)


def _event(kind: str, data_id: str) -> ConfigKeyEvent:
    return ConfigKeyEvent(kind="added" if kind == "added" else "removed", key=ConfigKey(data_id=data_id, group="g"))


def _watches(fake: FakeRpc) -> list[tuple[str, str | None, bool, list[str] | None]]:
    return [
        (item.session, item.message.watch_type, item.message.initializing, item.message.received_group_keys)
        for item in fake.sent
        if isinstance(item.message, ConfigFuzzyWatchRequest)
    ]


async def _next(events: AsyncIterator[ConfigKeyEvent], count: int) -> list[ConfigKeyEvent]:
    return [await anext(events) for _ in range(count)]


async def test_a_server_without_fuzzy_watch_refuses_on_entering() -> None:
    fake = FakeRpc()
    fake.connect(abilities={})

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches:
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                async with watches.watch(_APPS):
                    raise AssertionError("watching")

    assert _watches(fake) == []


async def test_entering_while_disconnected_waits_for_a_session_instead_of_refusing() -> None:
    fake = FakeRpc()
    entered = anyio.Event()

    async def watch(watches: FuzzyWatches) -> None:
        async with watches.watch(_APPS):
            entered.set()

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, anyio.create_task_group() as task_group:
            task_group.start_soon(watch, watches)
            await wait_all_tasks_blocked()
            fake.connect(abilities=_FUZZY)
            await entered.wait()

    assert _watches(fake)[0] == ("session-1", "WATCH", True, [])


async def test_a_watch_yields_the_synced_keys_then_the_keys_that_start_and_stop_matching() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as events:
            watches.synced(_sync(("app2+g", "ADD_CONFIG"), ("app1+g", "ADD_CONFIG")))
            first = await _next(events, 2)
            watches.changed(ConfigFuzzyWatchChangeNotifyRequest(group_key="app3+g", change_type="ADD_CONFIG"))
            watches.changed(ConfigFuzzyWatchChangeNotifyRequest(group_key="other+g", change_type="ADD_CONFIG"))
            watches.changed(ConfigFuzzyWatchChangeNotifyRequest(group_key="app1+g", change_type="DELETE_CONFIG"))
            later = await _next(events, 2)

    assert first + later == [
        _event("added", "app1"),
        _event("added", "app2"),
        _event("added", "app3"),
        _event("removed", "app1"),
    ]


async def test_a_watch_whose_wait_timed_out_yields_every_later_event() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as events:
            watches.synced(_sync(("app1+g", "ADD_CONFIG")))
            first = await _next(events, 1)
            with anyio.move_on_after(0.05) as waiting:
                await anext(events)
            watches.synced(_sync(("app3+g", "ADD_CONFIG"), ("app2+g", "ADD_CONFIG")))
            later = await _next(events, 2)

    assert waiting.cancelled_caught
    assert first + later == [_event("added", "app1"), _event("added", "app2"), _event("added", "app3")]


async def test_joins_waiting_for_a_refused_watch_all_fail_and_the_next_join_watches_afresh() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)
    answering = anyio.Event()
    failures: list[ServerError] = []

    async def refuse(request: ConfigFuzzyWatchRequest) -> ServerError:
        await answering.wait()
        return ServerError("fuzzy watch pattern over limit", code=50310)

    async def watch(watches: FuzzyWatches) -> None:
        try:
            async with watches.watch(_APPS):
                raise AssertionError("watching")
        except ServerError as exc:
            failures.append(exc)

    fake.answer(ConfigFuzzyWatchRequest, refuse)
    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(watch, watches)
                await fake.requested(ConfigFuzzyWatchRequest)
                task_group.start_soon(watch, watches)
                await wait_all_tasks_blocked()
                answering.set()
            fake.answer(ConfigFuzzyWatchRequest, ConfigFuzzyWatchResponse())
            async with watches.watch(_APPS):
                pass

    assert [failure.code for failure in failures] == [50310, 50310]
    assert [kind for _, kind, _, _ in _watches(fake)].count("WATCH") == 2


async def test_a_new_session_watches_again_with_the_keys_received_once_initialized() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as events:
            watches.synced(_sync(("app1+g", "ADD_CONFIG")))
            watches.synced(_sync(sync_type="FINISH_FUZZY_WATCH_INIT_NOTIFY"))
            await anext(events)
            fake.connect(abilities=_FUZZY)
            await fake.requested(ConfigFuzzyWatchRequest, 2)

    assert _watches(fake)[:2] == [("session-1", "WATCH", True, []), ("session-2", "WATCH", False, ["app1+g"])]


async def test_a_reconnection_to_a_server_without_fuzzy_watch_ends_the_watch_with_an_error() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as events:
            await wait_all_tasks_blocked()
            watches.synced(_sync(("app1+g", "ADD_CONFIG")))
            first = await anext(events)
            fake.connect(abilities={})
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                await anext(events)

    assert first == _event("added", "app1")
    assert _watches(fake) == [("session-1", "WATCH", True, [])]


async def test_a_refusal_after_a_reconnection_ends_the_watch_with_the_server_error() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as events:
            fake.answer(ConfigFuzzyWatchRequest, ServerError("over limit", code=50311))
            fake.connect(abilities=_FUZZY)
            with pytest.raises(ServerError, match="over limit"):
                await anext(events)


async def test_a_watch_started_after_a_refusal_watches_afresh_while_the_refused_one_is_still_open() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)
    refusing = True

    def refuse_watches(request: ConfigFuzzyWatchRequest) -> ConfigFuzzyWatchResponse | ServerError:
        if refusing and request.watch_type == "WATCH":
            return ServerError("over limit", code=50311)
        return ConfigFuzzyWatchResponse()

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as old:
            fake.answer(ConfigFuzzyWatchRequest, refuse_watches)
            fake.connect(abilities=_FUZZY)
            with pytest.raises(ServerError, match="over limit"):
                await anext(old)
            # The caller of the refused watch has not left its block yet when the server has room again.
            refusing = False
            async with watches.watch(_APPS) as new:
                watches.synced(_sync(("app1+g", "ADD_CONFIG")))
                first = await anext(new)
                fake.connect(abilities=_FUZZY)
                await fake.requested(ConfigFuzzyWatchRequest, 4)
                await wait_all_tasks_blocked()
        await wait_all_tasks_blocked()

    assert first == _event("added", "app1")
    # The new watch takes the place of the refused one before its cancellation is sent, so the pattern is
    # watched again without one; a refused watch that nothing follows is still cancelled.
    assert _watches(fake) == [
        ("session-1", "WATCH", True, []),
        ("session-2", "WATCH", True, []),
        ("session-2", "WATCH", True, []),
        ("session-3", "WATCH", True, ["app1+g"]),
        ("session-3", "CANCEL_WATCH", False, None),
    ]


async def test_the_last_watch_of_a_pattern_cancels_it_and_a_cancelled_one_leaves_it_to_the_background() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches:
            async with watches.watch(_APPS), watches.watch(_APPS):
                pass
            with anyio.CancelScope() as scope:
                async with watches.watch(_APPS):
                    scope.cancel()
                    await anyio.sleep_forever()
            await fake.requested(ConfigFuzzyWatchRequest, 4)

    assert [kind for _, kind, _, _ in _watches(fake)] == ["WATCH", "CANCEL_WATCH", "WATCH", "CANCEL_WATCH"]


async def test_closing_ends_every_fuzzy_watch() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as events:
            watches.close()
            rest = [event async for event in events]

    assert rest == []


@pytest.mark.parametrize(
    "raw", ["app1", "app1+g+ns+more", "+g", "app1+"], ids=["one-part", "four-parts", "no-id", "no-group"]
)
async def test_a_key_the_server_spells_unreadably_is_ignored(raw: str) -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as events:
            watches.synced(_sync((raw, "ADD_CONFIG"), ("app2+g", "ADD_CONFIG")))
            watches.changed(ConfigFuzzyWatchChangeNotifyRequest(group_key=raw, change_type="ADD_CONFIG"))
            watches.changed(ConfigFuzzyWatchChangeNotifyRequest(group_key="app3+g", change_type="ADD_CONFIG"))
            seen = await _next(events, 2)

    assert seen == [_event("added", "app2"), _event("added", "app3")]


async def test_a_refusal_after_a_reconnection_that_is_not_over_the_limit_is_retried() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)
    refusals = [ServerError("busy", code=500)]

    def refuse_once(request: ConfigFuzzyWatchRequest) -> ConfigFuzzyWatchResponse | ServerError:
        return refusals.pop() if refusals and request.watch_type == "WATCH" else ConfigFuzzyWatchResponse()

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS):
            fake.answer(ConfigFuzzyWatchRequest, refuse_once)
            fake.connect(abilities=_FUZZY)
            await fake.requested(ConfigFuzzyWatchRequest, 3)

    assert [(session, kind) for session, kind, _, _ in _watches(fake)][:3] == [
        ("session-1", "WATCH"),
        ("session-2", "WATCH"),
        ("session-2", "WATCH"),
    ]


async def test_a_sync_for_a_pattern_that_is_not_watched_is_ignored() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)
    other = ConfigFuzzyWatchSyncRequest(
        group_key_pattern="public>>g>>other*",
        contexts=[ConfigFuzzyWatchContext(group_key="other1+g", changed_type="ADD_CONFIG")],
        sync_type="FUZZY_WATCH_INIT_NOTIFY",
    )

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_APPS) as events:
            watches.synced(other)
            watches.synced(_sync(("app1+g", "ADD_CONFIG")))
            first = await anext(events)

    assert first == _event("added", "app1")


async def test_a_watch_ended_by_a_server_without_fuzzy_watch_sends_no_cancel_there() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches:
            with pytest.raises(UnsupportedError):
                await _read_until_unsupported(fake, watches)
            await wait_all_tasks_blocked()

    assert _watches(fake) == [("session-1", "WATCH", True, [])]


async def test_the_last_watch_that_leaves_on_a_server_without_fuzzy_watch_sends_no_cancel_there() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches:
            async with watches.watch(_APPS):
                # The watch leaves before the new session has ended it.
                fake.connect(abilities={})
            await wait_all_tasks_blocked()

    assert _watches(fake) == [("session-1", "WATCH", True, [])]


async def _read_until_unsupported(fake: FakeRpc, watches: FuzzyWatches) -> None:
    async with watches.watch(_APPS) as events:
        watches.synced(_sync(("app1+g", "ADD_CONFIG")))
        await anext(events)
        fake.connect(abilities={})
        await anext(events)
