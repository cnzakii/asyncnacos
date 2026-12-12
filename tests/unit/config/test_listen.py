import logging
from collections.abc import AsyncGenerator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager

import anyio
import msgspec
import pytest
from support.fake_config import FakeConfigServer, md5
from support.fake_rpc import FakeRpc
from support.helpers import FAST, unanswered
from support.memory_storage import MemoryStorage
from support.tasks import library_tasks, wait_all_tasks_blocked

from asyncnacos.config.filters import ConfigFilter
from asyncnacos.config.listen import Watches, failover_item, local_key
from asyncnacos.config.models import ConfigDraft, ConfigItem, ConfigKey
from asyncnacos.core import reconcile
from asyncnacos.core.local import LocalData
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import AuthError, ServerError
from asyncnacos.protocol import Response
from asyncnacos.protocol.messages.config import (
    ConfigBatchListenRequest,
    ConfigChangeBatchListenResponse,
    ConfigContext,
    ConfigListenContext,
    ConfigQueryRequest,
)

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_KEY = ConfigKey(data_id="d", group="g")


@asynccontextmanager
async def _watching(
    fake: FakeRpc, storage: MemoryStorage | None = None, *, filters: Sequence[ConfigFilter] = (), **options: float
) -> AsyncGenerator[Watches]:
    async with (
        fake.open(unanswered) as rpc,
        LocalData[ConfigItem | None](storage, type=ConfigItem | None, failover=failover_item) as local,
        anyio.create_task_group() as task_group,
    ):
        watches = Watches(rpc, local, namespace="ns", filters=filters, backoff=FAST, timeout=1.0, **options)
        task_group.start_soon(each_session, rpc, watches.serve)
        task_group.start_soon(watches.follow_failover)
        await wait_all_tasks_blocked()
        yield watches
        watches.close()
        task_group.cancel_scope.cancel()


def _item(content: str, *, data_id: str = "d") -> ConfigItem:
    return ConfigItem(data_id=data_id, group="g", content=content, md5=md5(content), type="yaml")


def _listens(fake: FakeRpc, session: str) -> list[tuple[bool, list[str]]]:
    return [
        (item.message.listen, [context.data_id or "" for context in item.message.config_listen_contexts])
        for item in fake.sent
        if isinstance(item.message, ConfigBatchListenRequest) and item.session == session
    ]


async def test_a_watch_yields_the_current_value_then_the_value_after_a_change_push() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "a"
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, watches.watch(_KEY) as values:
            first = await anext(values)
            await fake.requested(ConfigBatchListenRequest)
            server.contents[("d", "g")] = "b"
            watches.changed(_KEY)
            second = await anext(values)

    assert (first, second) == (_item("a"), _item("b"))
    assert [item.headers for item in fake.sent if isinstance(item.message, ConfigQueryRequest)] == [
        {"notify": "false"},
        {"notify": "true"},
    ]


async def test_a_watch_whose_wait_timed_out_yields_the_next_change() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "a"
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, watches.watch(_KEY) as values:
            await anext(values)
            with anyio.move_on_after(0.05) as waiting:
                await anext(values)
            server.contents[("d", "g")] = "b"
            watches.changed(_KEY)
            changed = await anext(values)

    assert (waiting.cancelled_caught, changed) == (True, _item("b"))


async def test_a_watch_yields_none_while_the_configuration_is_missing_then_its_value() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, watches.watch(_KEY) as values:
            first = await anext(values)
            await fake.requested(ConfigBatchListenRequest)
            server.contents[("d", "g")] = "a"
            watches.changed(_KEY)
            second = await anext(values)

    assert (first, second) == (None, _item("a"))


async def test_the_listen_sends_the_md5_held_and_a_refresh_saves_the_snapshot() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "a"
    storage = MemoryStorage()
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake, storage) as watches, watches.watch(_KEY) as values:
            await anext(values)
            server.contents[("d", "g")] = "b"
            watches.changed(_KEY)
            await anext(values)
            await wait_all_tasks_blocked()

    # A key is listened to with the md5 of the content read last: after its first read, when the push has it
    # compared, and after the read of the change.
    assert [request.config_listen_contexts for request in fake.sent_of(ConfigBatchListenRequest)[:3]] == [
        [ConfigListenContext(group="g", md5=md5(content), data_id="d", tenant="ns")] for content in "aab"
    ]
    assert (
        storage.snapshots[local_key("ns", _KEY)]
        == b'{"data_id":"d","group":"g","content":"b","md5":"'
        + md5("b").encode()
        + b'","type":"yaml","encrypted_data_key":null,"last_modified":null}'
    )


async def test_watches_of_one_key_share_one_read_and_the_last_exit_stops_listening() -> None:
    fake = FakeRpc()
    FakeConfigServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches:
            async with watches.watch(_KEY), watches.watch(_KEY):
                await fake.requested(ConfigBatchListenRequest)
            reads = len(fake.sent_of(ConfigQueryRequest))
            listens = _listens(fake, "session-1")

    assert reads == 1
    assert (listens[0], listens[-1]) == ((True, ["d"]), (False, ["d"]))


async def test_a_configuration_the_server_refuses_to_read_keeps_no_other_change_from_the_watches() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    keys = [ConfigKey(data_id=f"d{index}", group="g") for index in range(5)]
    server.contents.update({(key.data_id, "g"): "a" for key in keys})
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, AsyncExitStack() as stack:
            values = [await stack.enter_async_context(watches.watch(key)) for key in keys]
            [await anext(each) for each in values]
            fake.drop()
            server.contents.update({(key.data_id, "g"): "b" for key in keys})
            server.refusing[("d2", "g")] = AuthError("permission denied", code=403)
            fake.connect()
            changed = [await anext(each) for index, each in enumerate(values) if index != 2]

    assert changed == [_item("b", data_id=key.data_id) for key in keys if key.data_id != "d2"]


async def test_a_configuration_the_server_refuses_to_listen_to_keeps_no_other_watch_from_its_changes_on_any_session(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    keys = [ConfigKey(data_id=f"d{index}", group="g") for index in range(5)]
    server.contents.update({(key.data_id, "g"): "a" for key in keys})
    refusing = False

    async def listen(request: ConfigBatchListenRequest) -> Response | ServerError:
        # The server refuses a whole batch for one key of it, as for a data id that it does not accept.
        if refusing and any(context.data_id == "d2" for context in request.config_listen_contexts):
            return ServerError("the data id is invalid", code=400)
        return await server._listen(request)

    fake.answer(ConfigBatchListenRequest, listen)
    fake.connect()
    changed: list[list[ConfigItem | None]] = []

    with anyio.fail_after(5), caplog.at_level(logging.WARNING, logger="asyncnacos"):
        async with _watching(fake) as watches, AsyncExitStack() as stack:
            values = [await stack.enter_async_context(watches.watch(key)) for key in keys]
            [await anext(each) for each in values]
            refusing = True
            # On the session that listened to all of them, then on the next one, which listens to none yet.
            server.contents.update({(key.data_id, "g"): "b" for key in keys})
            for key in keys:
                watches.changed(key)
            changed.append([await anext(each) for index, each in enumerate(values) if index != 2])
            fake.drop()
            server.contents.update({(key.data_id, "g"): "c" for key in keys})
            fake.connect()
            changed.append([await anext(each) for index, each in enumerate(values) if index != 2])
            await wait_all_tasks_blocked()
            # The requests that the first session took with it are reported too, without a key.
            reported = {record.getMessage().split(";")[0] for record in caplog.records if "for " in record.getMessage()}

    assert changed == [[_item(content, data_id=key.data_id) for key in keys if key.data_id != "d2"] for content in "bc"]
    # The batch is split down to the key that the server refuses, which alone is reported and retried.
    assert (True, ["d0", "d1"]) in _listens(fake, "session-2")
    assert (True, ["d3", "d4"]) in _listens(fake, "session-2")
    assert reported == {"Could not listen to the watched configurations for ConfigKey(data_id='d2', group='g')"}


class _BusyOnce:
    """A filter that reads content in upper case, and fails the next read while `busy`."""

    busy = False

    def on_publish(self, draft: ConfigDraft) -> ConfigDraft:
        return draft

    def on_read(self, item: ConfigItem) -> ConfigItem:
        if self.busy:
            self.busy = False
            raise RuntimeError("the key store is busy")
        return msgspec.structs.replace(item, content=item.content.upper())


async def test_a_change_that_a_filter_failed_on_once_reaches_the_watch_at_the_retry() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "a"
    fake.connect()
    key_store = _BusyOnce()

    with anyio.fail_after(5):
        async with _watching(fake, filters=(key_store,)) as watches, watches.watch(_KEY) as values:
            first = await anext(values)
            server.contents[("d", "g")] = "b"
            key_store.busy = True
            watches.changed(_KEY)
            second = await anext(values)

    assert [None if item is None else item.content for item in (first, second)] == ["A", "B"]
    # The retry listens with the md5 of the content that the watch shows, so the server names the key again.
    assert len(fake.sent_of(ConfigQueryRequest)) == 3


async def test_a_watch_that_ends_while_a_new_session_replays_it_is_not_left_listening() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    fake.connect()
    leave = anyio.Event()

    async def watch(watches: Watches) -> None:
        async with watches.watch(_KEY):
            await leave.wait()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, anyio.create_task_group() as task_group:
            task_group.start_soon(watch, watches)
            await fake.requested(ConfigBatchListenRequest)
            server.listening = anyio.Event()
            fake.connect()
            await fake.requested(ConfigBatchListenRequest, 2)
            leave.set()
            await wait_all_tasks_blocked()
            server.listening.set()
            await fake.requested(ConfigBatchListenRequest, 3)

    assert _listens(fake, "session-2") == [(True, ["d"]), (False, ["d"])]


async def test_a_watch_whose_first_session_closed_at_once_is_listened_to_on_the_next() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.listening = anyio.Event()
    fake.connect()

    async def watch(watches: Watches) -> None:
        async with watches.watch(_KEY):
            entered.set()

    entered = anyio.Event()
    with anyio.fail_after(5):
        async with _watching(fake) as watches, anyio.create_task_group() as task_group:
            task_group.start_soon(watch, watches)
            await fake.requested(ConfigBatchListenRequest)
            fake.drop()
            server.listening.set()
            fake.connect()
            # The watch that was entering when the session closed enters on the next one.
            await entered.wait()

    assert _listens(fake, "session-2")[0] == (True, ["d"])


async def test_a_cancelled_watch_is_unlistened_in_the_background() -> None:
    fake = FakeRpc()
    FakeConfigServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches:
            with anyio.CancelScope() as scope:
                async with watches.watch(_KEY):
                    await fake.requested(ConfigBatchListenRequest)
                    scope.cancel()
                    await anyio.sleep_forever()
            await fake.requested(ConfigBatchListenRequest, 2)

    assert _listens(fake, "session-1") == [(True, ["d"]), (False, ["d"])]


async def test_a_failed_unlisten_does_not_raise_and_is_retried_in_the_background() -> None:
    fake = FakeRpc()
    FakeConfigServer(fake)
    failures = [ServerError("busy", code=500)]

    def listen(request: ConfigBatchListenRequest) -> Response | ServerError:
        if not request.listen and failures:
            return failures.pop()
        return ConfigChangeBatchListenResponse()

    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches:
            async with watches.watch(_KEY):
                await fake.requested(ConfigBatchListenRequest)
                fake.answer(ConfigBatchListenRequest, listen)
            await fake.requested(ConfigBatchListenRequest, 3)

    assert _listens(fake, "session-1") == [(True, ["d"]), (False, ["d"]), (False, ["d"])]


async def test_every_watched_key_is_listened_to_again_after_the_resync_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(reconcile, "RESYNC", 0.05)
    fake = FakeRpc()
    FakeConfigServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, watches.watch(_KEY):
            await fake.requested(ConfigBatchListenRequest, 3)

    assert _listens(fake, "session-1")[:3] == [(True, ["d"])] * 3


async def test_3001_watched_keys_are_listened_to_in_batches_of_3000() -> None:
    fake = FakeRpc()
    FakeConfigServer(fake)
    keys = [ConfigKey(data_id=f"d{index}", group="g") for index in range(3001)]
    fake.connect()

    with anyio.fail_after(20):
        async with _watching(fake) as watches, AsyncExitStack() as stack:
            for key in keys:
                await stack.enter_async_context(watches.watch(key))
            # Each was read and listened to on its own; the next session is sent all of them together.
            fake.connect()
            await fake.requested(ConfigBatchListenRequest, 3001 + 2)
            sizes = [len(contexts) for _, contexts in _listens(fake, "session-2")]
            stack.pop_all()

    assert (len(_listens(fake, "session-1")), sorted(sizes)) == (3001, [1, 3000])


async def test_a_failover_edit_reaches_the_watches_in_the_next_round() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "server"
    storage = MemoryStorage()
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake, storage, failover_interval=0.01) as watches, watches.watch(_KEY) as values:
            first = await anext(values)
            storage.failover[local_key("ns", _KEY)] = b"local"
            second = await anext(values)
            del storage.failover[local_key("ns", _KEY)]
            third = await anext(values)

    local = ConfigItem(data_id="d", group="g", content="local", md5=md5("local"))
    assert (first, second, third) == (_item("server"), local, _item("server"))


async def test_a_watch_that_starts_on_failover_data_keeps_it_when_the_server_value_arrives() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "server"
    storage = MemoryStorage()
    storage.failover[local_key("ns", _KEY)] = b"local"
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake, storage, failover_interval=60) as watches, watches.watch(_KEY) as values:
            first = await anext(values)
            await fake.requested(ConfigQueryRequest)
            await wait_all_tasks_blocked()
            async with watches.watch(_KEY) as again:
                current = await anext(again)

    local = ConfigItem(data_id="d", group="g", content="local", md5=md5("local"))
    assert (first, current) == (local, local)


@pytest.mark.parametrize("content", ["server", None], ids=["stored", "missing"])
async def test_deleting_failover_data_before_the_server_answered_keeps_it_until_the_server_does(
    content: str | None,
) -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    if content is not None:
        server.contents[("d", "g")] = content
    storage = MemoryStorage()
    storage.failover[local_key("ns", _KEY)] = b"local"

    with anyio.fail_after(5):
        async with _watching(fake, storage, failover_interval=0.01) as watches, watches.watch(_KEY) as values:
            first = await anext(values)
            del storage.failover[local_key("ns", _KEY)]
            # Several rounds of failover reads see the data gone while no server answers.
            await anyio.sleep(0.1)
            fake.connect()
            second = await anext(values)

    local = ConfigItem(data_id="d", group="g", content="local", md5=md5("local"))
    assert (first, second) == (local, None if content is None else _item("server"))


async def test_a_slow_reader_skips_to_the_latest_value() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "a"
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, watches.watch(_KEY) as values:
            await anext(values)
            for count, content in enumerate(["b", "c"], start=2):
                server.contents[("d", "g")] = content
                watches.changed(_KEY)
                await fake.requested(ConfigQueryRequest, count)
            latest = await anext(values)

    assert latest == _item("c")


async def test_closing_ends_every_watch_and_leaves_no_task() -> None:
    fake = FakeRpc()
    FakeConfigServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, watches.watch(_KEY) as values:
            await anext(values)
            watches.close()
            rest = [value async for value in values]
        tasks = library_tasks()

    assert (rest, tasks) == ([], [])


async def test_a_change_the_server_lists_or_pushes_for_a_key_that_is_not_watched_is_not_read() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "a"
    unwatched = ConfigContext(data_id="other", group="g", tenant="ns")
    fake.answer(ConfigBatchListenRequest, ConfigChangeBatchListenResponse(changed_configs=[unwatched]))
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches, watches.watch(_KEY) as values:
            await anext(values)
            watches.changed(ConfigKey(data_id="other", group="g"))
            await wait_all_tasks_blocked()

    assert [request.data_id for request in fake.sent_of(ConfigQueryRequest)] == ["d"]


async def test_a_watch_left_by_an_exception_is_unlistened_by_the_reconciler() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "a"
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches:
            with pytest.raises(LookupError):
                await _fail_once_listened(fake, watches)
            await fake.requested(ConfigBatchListenRequest, 2)

    assert _listens(fake, "session-1") == [(True, ["d"]), (False, ["d"])]


async def _fail_once_listened(fake: FakeRpc, watches: Watches) -> None:
    async with watches.watch(_KEY):
        await fake.requested(ConfigBatchListenRequest)
        raise LookupError


async def test_a_watch_cancelled_while_the_server_is_asked_about_its_change_is_unlistened_instead_of_read() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    server.contents[("d", "g")] = "a"
    fake.connect()

    with anyio.fail_after(5):
        async with _watching(fake) as watches:
            with anyio.CancelScope() as scope:
                async with watches.watch(_KEY):
                    await fake.requested(ConfigBatchListenRequest)
                    await wait_all_tasks_blocked()
                    server.contents[("d", "g")] = "b"
                    server.listening = anyio.Event()
                    watches.changed(_KEY)
                    await fake.requested(ConfigBatchListenRequest, 2)
                    scope.cancel()
                    await anyio.sleep_forever()
            server.listening.set()
            await fake.requested(ConfigBatchListenRequest, 3)
            await wait_all_tasks_blocked()

    assert _listens(fake, "session-1") == [(True, ["d"]), (True, ["d"]), (False, ["d"])]
    # The read of the first watch alone: the change is not read for a watch that ended.
    assert len(fake.sent_of(ConfigQueryRequest)) == 1
