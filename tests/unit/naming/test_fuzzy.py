from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager

import anyio
import pytest
from support.fake_rpc import FakeRpc
from support.helpers import FAST, unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import ServerError, UnsupportedError
from asyncnacos.naming.fuzzy import FuzzyWatches
from asyncnacos.naming.models import ServiceKey, ServiceKeyEvent, ServicePattern
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages.naming import (
    NamingFuzzyWatchChangeNotifyRequest,
    NamingFuzzyWatchContext,
    NamingFuzzyWatchRequest,
    NamingFuzzyWatchSyncRequest,
)

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_FUZZY = {"fuzzyWatch": True}
_ORDERS = ServicePattern(service="order*", group="g")
_PATTERN = "public>>g>>order*"


@asynccontextmanager
async def _fuzzy(fake: FakeRpc) -> AsyncGenerator[FuzzyWatches]:
    async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
        watches = FuzzyWatches(rpc, namespace="public", backoff=FAST, timeout=1.0)
        task_group.start_soon(each_session, rpc, watches.serve)
        await wait_all_tasks_blocked()
        yield watches
        watches.close()
        task_group.cancel_scope.cancel()


def _sync(*keys: tuple[str, str], sync_type: str = "FUZZY_WATCH_INIT_NOTIFY") -> NamingFuzzyWatchSyncRequest:
    contexts = [NamingFuzzyWatchContext(service_key=key, changed_type=kind) for key, kind in keys]
    return NamingFuzzyWatchSyncRequest(group_key_pattern=_PATTERN, contexts=contexts, sync_type=sync_type)


def _change(service: str, kind: str) -> NamingFuzzyWatchChangeNotifyRequest:
    return NamingFuzzyWatchChangeNotifyRequest(service_key=f"public@@g@@{service}", changed_type=kind)


def _event(kind: str, service: str) -> ServiceKeyEvent:
    return ServiceKeyEvent(kind="added" if kind == "added" else "removed", key=ServiceKey(service=service, group="g"))


def _watches(fake: FakeRpc) -> list[tuple[str, str | None, bool, list[str] | None]]:
    return [
        (item.session, item.message.watch_type, item.message.initializing, item.message.received_group_keys)
        for item in fake.sent
        if isinstance(item.message, NamingFuzzyWatchRequest)
    ]


async def _next(events: AsyncIterator[ServiceKeyEvent], count: int) -> list[ServiceKeyEvent]:
    return [await anext(events) for _ in range(count)]


async def test_a_server_without_fuzzy_watch_refuses_on_entering() -> None:
    fake = FakeRpc()
    fake.connect(abilities={})

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches:
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                async with watches.watch(_ORDERS):
                    raise AssertionError("watching")

    assert _watches(fake) == []


async def test_a_watch_yields_the_synced_services_then_those_that_start_and_stop_matching() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_ORDERS) as events:
            watches.synced(_sync(("public@@g@@orders-b", "ADD_SERVICE"), ("public@@g@@orders-a", "ADD_SERVICE")))
            first = await _next(events, 2)
            watches.changed(_change("orders-c", "INSTANCE_CHANGED"))
            watches.changed(_change("users", "ADD_SERVICE"))
            watches.changed(_change("orders-c", "HEART_BEAT"))
            watches.changed(_change("orders-a", "DELETE_SERVICE"))
            later = await _next(events, 2)

    assert first + later == [
        _event("added", "orders-a"),
        _event("added", "orders-b"),
        _event("added", "orders-c"),
        _event("removed", "orders-a"),
    ]
    resource = next(item.resource for item in fake.sent if isinstance(item.message, NamingFuzzyWatchRequest))
    assert resource == Resource(module="naming", namespace="public")


async def test_a_new_session_watches_again_with_the_services_received() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_ORDERS) as events:
            watches.synced(_sync(("public@@g@@orders", "ADD_SERVICE")))
            watches.synced(_sync(sync_type="FINISH_FUZZY_WATCH_INIT_NOTIFY"))
            await anext(events)
            fake.connect(abilities=_FUZZY)
            await fake.requested(NamingFuzzyWatchRequest, 2)

    assert _watches(fake)[:2] == [
        ("session-1", "WATCH", True, []),
        ("session-2", "WATCH", False, ["public@@g@@orders"]),
    ]


async def test_reconnecting_to_a_server_without_fuzzy_watch_ends_the_watch_with_an_error() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_ORDERS) as events:
            fake.connect(abilities={})
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                await anext(events)


async def test_a_watch_refused_again_after_a_reconnection_ends_with_the_refusal() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_ORDERS) as events:
            fake.answer(NamingFuzzyWatchRequest, ServerError("too many patterns", code=50310))
            fake.connect(abilities=_FUZZY)
            with pytest.raises(ServerError, match="too many patterns"):
                await anext(events)


async def test_the_last_watch_leaving_cancels_the_watch_on_the_server() -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_ORDERS), watches.watch(_ORDERS):
            pass

    assert [(kind, initializing) for _, kind, initializing, _ in _watches(fake)] == [
        ("WATCH", True),
        ("CANCEL_WATCH", False),
    ]


@pytest.mark.parametrize(
    "raw", ["g@@orders-x", "public@@@@orders-x", "@@g@@orders-x"], ids=["two-parts", "no-group", "no-namespace"]
)
async def test_a_service_key_the_server_spells_unreadably_is_ignored(raw: str) -> None:
    fake = FakeRpc()
    fake.connect(abilities=_FUZZY)

    with anyio.fail_after(5):
        async with _fuzzy(fake) as watches, watches.watch(_ORDERS) as events:
            watches.synced(_sync((raw, "ADD_SERVICE"), ("public@@g@@orders-a", "ADD_SERVICE")))
            watches.changed(NamingFuzzyWatchChangeNotifyRequest(service_key=raw, changed_type="ADD_SERVICE"))
            watches.changed(_change("orders-b", "ADD_SERVICE"))
            seen = await _next(events, 2)

    assert seen == [_event("added", "orders-a"), _event("added", "orders-b")]
