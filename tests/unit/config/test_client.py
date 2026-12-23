from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import Any

import anyio
import msgspec
import pytest
from support.fake_config import FakeConfigServer, md5
from support.fake_nacos import FakeNacos, client_args
from support.fake_rpc import FakeRpc, Sent
from support.helpers import unanswered
from support.memory_storage import MemoryStorage
from support.tasks import library_tasks

from asyncnacos.config import ConfigClient, ConfigDraft, ConfigFilter, ConfigItem, ConfigKey, ConfigKeyEvent
from asyncnacos.config.client import Configs
from asyncnacos.config.listen import failover_item, local_key
from asyncnacos.core.local import LocalData
from asyncnacos.exceptions import (
    AuthError,
    ConflictError,
    ServerError,
    UnansweredError,
    UnavailableError,
)
from asyncnacos.protocol import Resource, Response
from asyncnacos.protocol.messages.config import (
    ConfigBatchListenRequest,
    ConfigChangeBatchListenResponse,
    ConfigChangeNotifyRequest,
    ConfigChangeNotifyResponse,
    ConfigContext,
    ConfigFuzzyWatchChangeNotifyRequest,
    ConfigFuzzyWatchChangeNotifyResponse,
    ConfigFuzzyWatchContext,
    ConfigFuzzyWatchRequest,
    ConfigFuzzyWatchResponse,
    ConfigFuzzyWatchSyncRequest,
    ConfigFuzzyWatchSyncResponse,
    ConfigPublishRequest,
    ConfigPublishResponse,
    ConfigQueryRequest,
    ConfigQueryResponse,
    ConfigRemoveRequest,
)
from asyncnacos.protocol.messages.connection import ErrorResponse, HealthCheckRequest
from asyncnacos.protocol.messages.naming import NotifySubscriberRequest

pytestmark = pytest.mark.anyio

_KEY = ConfigKey(data_id="d", group="g")
_RESOURCE = Resource(module="config", namespace="ns", group="g", name="d")


class _Tag:
    """A filter that appends its name to what is published and removes it from what is read."""

    def __init__(self, name: str) -> None:
        self._name = name

    def on_publish(self, draft: ConfigDraft) -> ConfigDraft:
        return msgspec.structs.replace(draft, content=f"{draft.content}+{self._name}")

    def on_read(self, item: ConfigItem) -> ConfigItem:
        return msgspec.structs.replace(item, content=item.content.removesuffix(f"+{self._name}"))


@asynccontextmanager
async def _configs(
    fake: FakeRpc,
    storage: MemoryStorage | None = None,
    *,
    filters: Sequence[ConfigFilter] = (),
    app_name: str | None = None,
) -> AsyncGenerator[Configs]:
    async with (
        fake.open(unanswered) as rpc,
        LocalData[ConfigItem | None](storage, type=ConfigItem | None, failover=failover_item) as local,
    ):
        yield Configs(rpc, local, namespace="ns", filters=filters, app_name=app_name)


def _item(content: str) -> ConfigItem:
    return ConfigItem(data_id="d", group="g", content=content, md5=md5(content), type="yaml")


async def test_get_reads_the_server_without_the_notify_flag_and_saves_the_snapshot() -> None:
    fake = FakeRpc()
    FakeConfigServer(fake).contents[("d", "g")] = "a: 1"
    storage = MemoryStorage()
    fake.connect()

    async with _configs(fake, storage) as configs:
        item = await configs.get(_KEY)

    assert item == _item("a: 1")
    assert fake.sent == [
        Sent(
            message=ConfigQueryRequest(data_id="d", group="g", tenant="ns"),
            resource=_RESOURCE,
            session="session-1",
            headers={"notify": "false"},
        )
    ]
    assert msgspec.json.decode(storage.snapshots[local_key("ns", _KEY)], type=ConfigItem) == item


async def test_get_returns_none_for_a_missing_configuration() -> None:
    fake = FakeRpc()
    FakeConfigServer(fake)
    fake.connect()

    async with _configs(fake) as configs:
        item = await configs.get(_KEY)

    assert item is None


async def test_get_falls_back_to_the_snapshot_on_a_server_failure_but_not_on_a_refused_permission() -> None:
    fake = FakeRpc(timeout=0.05)
    storage = MemoryStorage()
    storage.snapshots[local_key("ns", _KEY)] = msgspec.json.encode(_item("saved"))

    async with _configs(fake, storage) as configs:
        offline = await configs.get(_KEY)
        fake.connect()
        fake.answer(ConfigQueryRequest, ServerError("boom", code=500))
        failed = await configs.get(_KEY)
        fake.answer(ConfigQueryRequest, AuthError("denied", code=403))
        with pytest.raises(AuthError, match="denied"):
            await configs.get(_KEY)

    assert (offline, failed) == (_item("saved"), _item("saved"))


async def test_get_raises_unavailable_when_no_server_answers_and_there_is_no_snapshot() -> None:
    fake = FakeRpc(timeout=0.05)

    async with _configs(fake, MemoryStorage()) as configs:
        with pytest.raises(UnavailableError):
            await configs.get(_KEY)


async def test_get_reads_the_failover_data_before_the_server_and_anew_each_time() -> None:
    fake = FakeRpc()
    FakeConfigServer(fake).contents[("d", "g")] = "server"
    storage = MemoryStorage()
    storage.failover[local_key("ns", _KEY)] = b"local"
    fake.connect()

    with anyio.fail_after(5):
        async with _configs(fake, storage) as configs:
            first = await configs.get(_KEY)
            storage.failover[local_key("ns", _KEY)] = b"edited"
            second = await configs.get(_KEY)

    assert [first, second] == [
        ConfigItem(data_id="d", group="g", content="local", md5=md5("local")),
        ConfigItem(data_id="d", group="g", content="edited", md5=md5("edited")),
    ]
    assert fake.sent_of(ConfigQueryRequest) == []


async def test_filters_process_a_publish_in_order_and_a_read_in_reverse_order() -> None:
    fake = FakeRpc()
    server = FakeConfigServer(fake)
    fake.answer(ConfigPublishRequest, lambda request: _store(server, request))
    fake.connect()

    async with _configs(fake, filters=[_Tag("one"), _Tag("two")]) as configs:
        await configs.publish(ConfigDraft(data_id="d", group="g", content="x"), cas_md5=None)
        item = await configs.get(_KEY)

    assert (server.contents[("d", "g")], item.content if item else None) == ("x+one+two", "x")


async def test_publish_sends_the_cas_md5_and_the_addition_map() -> None:
    fake = FakeRpc()
    fake.connect()
    draft = ConfigDraft(data_id="d", group="g", content="x", type="yaml", encrypted_data_key="k")

    async with _configs(fake, app_name="orders") as configs:
        await configs.publish(draft, cas_md5="abc")
        await configs.publish(ConfigDraft(data_id="d", group="g", content="y"), cas_md5=None)

    assert fake.sent_of(ConfigPublishRequest) == [
        ConfigPublishRequest(
            data_id="d",
            group="g",
            tenant="ns",
            content="x",
            cas_md5="abc",
            addition_map={"type": "yaml", "encryptedDataKey": "k", "appName": "orders"},
        ),
        ConfigPublishRequest(
            data_id="d",
            group="g",
            tenant="ns",
            content="y",
            addition_map={"type": "text", "encryptedDataKey": "", "appName": "orders"},
        ),
    ]


@pytest.mark.parametrize(
    "message", ["Cas publish fail, server md5 may have changed.", "cas publish fail,server md5 may have changed."]
)
async def test_publish_raises_conflict_when_the_cas_md5_no_longer_matches(message: str) -> None:
    fake = FakeRpc()
    fake.answer(ConfigPublishRequest, ServerError(message, code=500))
    fake.connect()

    async with _configs(fake) as configs:
        with pytest.raises(ConflictError, match="d of group g has changed") as caught:
            await configs.publish(ConfigDraft(data_id="d", group="g", content="x"), cas_md5="abc")

    assert caught.value.code == 500


@pytest.mark.parametrize("cas_md5", ["abc", None], ids=["cas", "plain"])
async def test_publish_raises_server_error_for_another_failure(cas_md5: str | None) -> None:
    fake = FakeRpc()
    fake.answer(ConfigPublishRequest, ServerError("too big", code=400))
    fake.connect()

    async with _configs(fake) as configs:
        with pytest.raises(ServerError, match="too big") as caught:
            await configs.publish(ConfigDraft(data_id="d", group="g", content="x"), cas_md5=cas_md5)

    assert type(caught.value) is ServerError


async def test_only_a_publish_without_cas_md5_may_be_sent_again_by_the_transport() -> None:
    fake = FakeRpc()
    fake.connect()

    async with _configs(fake) as configs:
        await configs.publish(ConfigDraft(data_id="d", group="g", content="x"), cas_md5="abc")
        await configs.publish(ConfigDraft(data_id="d", group="g", content="y"), cas_md5=None)

    assert [item.idempotent for item in fake.sent] == [False, True]


@pytest.mark.parametrize("cas_md5", ["abc", None], ids=["cas", "plain"])
async def test_a_publish_whose_connection_is_lost_after_the_server_wrote_it_is_sent_again_only_without_cas_md5(
    nacos: FakeNacos, cas_md5: str | None
) -> None:
    written: list[str] = []

    async def publish(request: ConfigPublishRequest, headers: object) -> Response:
        if request.cas_md5 is not None and written:
            # The content that the first request wrote no longer has the MD5 that the second one compares.
            return ErrorResponse(
                result_code=500, error_code=500, message="Cas publish fail, server md5 may have changed."
            )
        written.append(request.content or "")
        if len(written) == 1:
            nacos.connections[0].drop()
            await anyio.sleep_forever()
        return ConfigPublishResponse()

    nacos.handle(ConfigPublishRequest, publish)
    failure: UnavailableError | None = None

    with anyio.fail_after(5):
        async with ConfigClient(**client_args(nacos)) as config:
            try:
                await config.publish("d", "new", group="g", cas_md5=cas_md5)
            except UnavailableError as exc:
                failure = exc

    if cas_md5 is None:
        assert (failure, written) == (None, ["new", "new"])
    else:
        # Neither ConflictError, for a write that succeeded, nor a second write.
        assert isinstance(failure, UnansweredError)
        assert "may have handled it" in failure.message
        assert written == ["new"]


async def test_remove_sends_the_key() -> None:
    fake = FakeRpc()
    fake.connect()

    async with _configs(fake) as configs:
        await configs.remove(_KEY)

    assert fake.sent_of(ConfigRemoveRequest) == [ConfigRemoveRequest(data_id="d", group="g", tenant="ns")]


async def test_a_publish_and_a_removal_are_signed_for_the_configuration() -> None:
    fake = FakeRpc()
    fake.connect()

    async with _configs(fake) as configs:
        await configs.publish(ConfigDraft(data_id="d", group="g", content="x"), cas_md5=None)
        await configs.remove(_KEY)

    assert [sent.resource for sent in fake.sent] == [_RESOURCE, _RESOURCE]


async def test_is_healthy_says_whether_a_server_answers_a_health_check() -> None:
    fake = FakeRpc(timeout=0.05)

    async with _configs(fake) as configs:
        down = await configs.is_healthy()
        fake.connect()
        up = await configs.is_healthy()

    assert (down, up) == (False, True)
    assert fake.sent_of(HealthCheckRequest) == [HealthCheckRequest()]


@pytest.mark.parametrize(
    ("arguments", "match"),
    [
        pytest.param({"filters": [object()]}, "Expected `ConfigFilter`", id="filter"),
        pytest.param({"app_name": 1}, r"\$\.app_name", id="app-name"),
        pytest.param({"timeout": -1}, r"\$\.timeout", id="client-args"),
    ],
)
def test_the_constructor_validates_its_arguments(arguments: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        ConfigClient(servers=["127.0.0.1"], **arguments)


async def test_the_entry_points_validate_the_keys_before_sending(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with ConfigClient(**client_args(nacos)) as config:
            with pytest.raises(ValueError, match=r"\$\.data_id"):
                await config.get("a b")
            with pytest.raises(ValueError, match=r"\$\.content"):
                await config.publish("d", "  ")
            with pytest.raises(ValueError, match=r"\$\.group"):
                config.watch("d", group="")
            with pytest.raises(ValueError, match=r"\$\.data_id"):
                config.fuzzy_watch("a>>b")

    assert [name for name in nacos.received_types() if name.startswith("Config")] == []


async def test_the_client_labels_its_connection_and_answers_a_change_push_by_refreshing_the_watch(
    nacos: FakeNacos,
) -> None:
    contents = {"d": "a"}
    nacos.handle(
        ConfigQueryRequest, lambda request, headers: ConfigQueryResponse(content=contents["d"], md5=md5(contents["d"]))
    )
    nacos.handle(ConfigBatchListenRequest, lambda request, headers: _listened(request, md5(contents["d"])))

    with anyio.fail_after(5):
        async with (
            ConfigClient(**client_args(nacos), app_name="orders") as config,
            config.watch("d", group="g") as values,
        ):
            first = await anext(values)
            contents["d"] = "b"
            connection = await nacos.connected()
            answer = await connection.push(ConfigChangeNotifyRequest(data_id="d", group="g", tenant=""))
            second = await anext(values)

    assert (first.content if first else None, second.content if second else None) == ("a", "b")
    assert answer == ConfigChangeNotifyResponse(request_id=answer.request_id)
    assert (connection.setup.labels or {}).get("AppName") == "orders"


_BUSY = ConfigQueryResponse(
    result_code=500, error_code=400, message="requested file is being modified, please try later."
)


async def test_get_reads_again_while_the_server_says_the_configuration_is_being_modified(nacos: FakeNacos) -> None:
    answers = [_BUSY, _BUSY, ConfigQueryResponse(content="a", md5=md5("a"))]
    nacos.handle(ConfigQueryRequest, lambda request, headers: answers.pop(0))

    with anyio.fail_after(5):
        # No storage, so no snapshot to fall back on.
        async with ConfigClient(**client_args(nacos)) as config:
            item = await config.get("d", group="g")

    assert item == ConfigItem(data_id="d", group="g", content="a", md5=md5("a"))
    assert nacos.received_types().count("ConfigQueryRequest") == 3


async def test_a_watch_whose_read_after_a_change_finds_the_configuration_being_modified_yields_it_and_follows_on(
    nacos: FakeNacos,
) -> None:
    contents = {"d": "a"}
    # How many reads the server answers busy before the next one, after each change.
    busy = [0]

    def answer(request: ConfigQueryRequest, headers: object) -> Response:
        if busy[0]:
            busy[0] -= 1
            return _BUSY
        return ConfigQueryResponse(content=contents["d"], md5=md5(contents["d"]))

    nacos.handle(ConfigQueryRequest, answer)
    nacos.handle(ConfigBatchListenRequest, lambda request, headers: _listened(request, md5(contents["d"])))
    seen: list[str | None] = []

    with anyio.fail_after(5):
        async with ConfigClient(**client_args(nacos)) as config, config.watch("d", group="g") as values:
            seen.append((await anext(values) or _item("")).content)
            connection = await nacos.connected()
            for content in ("b", "c"):
                contents["d"], busy[0] = content, 2
                await connection.push(ConfigChangeNotifyRequest(data_id="d", group="g", tenant=""))
                seen.append((await anext(values) or _item("")).content)

    assert seen == ["a", "b", "c"]
    assert busy == [0]


async def test_closing_the_client_ends_its_watches_and_tasks(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, lambda request, headers: ConfigQueryResponse(content="a", md5=md5("a")))
    nacos.handle(ConfigBatchListenRequest, lambda request, headers: ConfigChangeBatchListenResponse())

    with anyio.fail_after(5):
        async with ConfigClient(**client_args(nacos)) as config, config.watch("d") as values:
            await anext(values)
            await config.__aexit__(None, None, None)
            rest = [value async for value in values]
        tasks = library_tasks()

    assert (rest, tasks) == ([], [])


async def test_a_method_outside_the_block_raises_runtime_error(nacos: FakeNacos) -> None:
    config = ConfigClient(**client_args(nacos))
    with pytest.raises(RuntimeError, match="inside its async with block"):
        await config.get("d")
    with anyio.fail_after(5):
        async with config:
            pass

    with pytest.raises(RuntimeError, match="inside its async with block"):
        config.watch("d")


async def test_an_exception_of_the_block_reaches_the_caller_unwrapped(nacos: FakeNacos) -> None:
    with anyio.fail_after(5), pytest.raises(LookupError, match="mine"):
        async with ConfigClient(**client_args(nacos)):
            raise LookupError("mine")

    assert library_tasks() == []


async def test_a_cancelled_client_releases_everything_at_once(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        with anyio.CancelScope() as scope:
            async with ConfigClient(**client_args(nacos)):
                scope.cancel()
                await anyio.sleep_forever()
        tasks = library_tasks()

    assert tasks == []


def _store(server: FakeConfigServer, request: ConfigPublishRequest) -> Response:
    server.contents[(request.data_id or "", request.group or "")] = request.content or ""
    return request.response_type()


def _listened(request: ConfigBatchListenRequest, current: str) -> Response:
    changed = [
        ConfigContext(group=context.group, data_id=context.data_id, tenant=context.tenant)
        for context in request.config_listen_contexts
        if context.md5 != current
    ]
    return ConfigChangeBatchListenResponse(changed_configs=changed)


async def test_the_client_answers_fuzzy_watch_pushes_and_yields_the_keys_they_carry(nacos: FakeNacos) -> None:
    nacos.handle(ConfigFuzzyWatchRequest, lambda request, headers: ConfigFuzzyWatchResponse())
    added = ConfigFuzzyWatchContext(group_key="d1+g", changed_type="ADD_CONFIG")

    with anyio.fail_after(5):
        async with ConfigClient(**client_args(nacos)) as config, config.fuzzy_watch("d*") as events:
            connection = await nacos.connected()
            watched = next(item.message for item in nacos.received if isinstance(item.message, ConfigFuzzyWatchRequest))
            synced = await connection.push(
                ConfigFuzzyWatchSyncRequest(
                    group_key_pattern=watched.group_key_pattern, sync_type="FUZZY_WATCH_INIT_NOTIFY", contexts=[added]
                )
            )
            first = await anext(events)
            changed = await connection.push(
                ConfigFuzzyWatchChangeNotifyRequest(group_key="d1+g", change_type="DELETE_CONFIG")
            )
            second = await anext(events)

    key = ConfigKey(data_id="d1", group="g")
    assert (first, second) == (ConfigKeyEvent(kind="added", key=key), ConfigKeyEvent(kind="removed", key=key))
    assert (synced, changed) == (
        ConfigFuzzyWatchSyncResponse(request_id="push-1"),
        ConfigFuzzyWatchChangeNotifyResponse(request_id="push-2"),
    )


async def test_entering_the_client_while_it_is_open_raises_and_entering_it_after_it_left_reconnects(
    nacos: FakeNacos,
) -> None:
    config = ConfigClient(**client_args(nacos))

    with anyio.fail_after(5):
        async with config:
            with pytest.raises(RuntimeError, match="ConfigClient is already open"):
                async with config:
                    raise AssertionError
            healthy = await config.is_healthy()
        async with config:
            again = await config.is_healthy()

    assert (healthy, again, len(nacos.connections)) == (True, True, 2)


async def test_a_push_of_another_service_gets_no_answer(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with ConfigClient(**client_args(nacos)):
            connection = await nacos.connected()
            with pytest.raises(TimeoutError):
                await connection.push(NotifySubscriberRequest(), timeout=0.2)


def test_repr_names_the_namespace() -> None:
    assert repr(ConfigClient(servers=["127.0.0.1"], namespace="dev")) == "ConfigClient(namespace='dev')"
