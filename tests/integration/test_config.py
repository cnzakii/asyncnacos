import hashlib
import uuid
from collections.abc import Callable
from pathlib import Path

import anyio
import httpx
import pytest
from support.memory_storage import MemoryStorage
from support.nacos_server import NacosServer
from support.tcp_proxy import TcpProxy

from asyncnacos.auth import PasswordAuth
from asyncnacos.config import ConfigClient, ConfigItem, ConfigKey, ConfigKeyEvent
from asyncnacos.exceptions import ConflictError, UnsupportedError
from asyncnacos.storage import FileStorage, Storage
from asyncnacos.storage.base import StorageKey
from asyncnacos.utils.backoff import Backoff

pytestmark = [pytest.mark.nacos, pytest.mark.anyio]


@pytest.fixture
def group() -> str:
    """A group no other test uses."""
    return f"asyncnacos-{uuid.uuid4().hex[:12]}"


def _client(server: NacosServer, credentials: PasswordAuth | None, storage: Storage | None = None) -> ConfigClient:
    return ConfigClient(servers=[str(server.address)], auth=credentials, timeout=10, storage=storage)


def _md5(content: str) -> str:
    return hashlib.md5(content.encode()).hexdigest()


async def _until(
    config: ConfigClient, data_id: str, group: str, wanted: Callable[[ConfigItem | None], bool]
) -> ConfigItem | None:
    """Return the value of a watch once it is wanted; the server makes a publish visible asynchronously."""
    async with config.watch(data_id, group=group) as values:
        async for item in values:
            if wanted(item):
                return item
    raise AssertionError("The watch ended")


async def _listeners(server: NacosServer, data_id: str, group: str) -> dict[str, str]:
    """Return the md5 that each listening client holds of a configuration, by client address, as the server says."""
    async with httpx.AsyncClient(base_url=f"http://{server.address}/nacos") as http:
        if server.version == 2:
            response = await http.get("/v1/cs/configs/listener", params={"dataId": data_id, "group": group})
            return response.raise_for_status().json()["lisentersGroupkeyStatus"]
        login = await http.post("/v3/auth/user/login", data={"username": server.username, "password": server.password})
        token = login.raise_for_status().json()["accessToken"]
        response = await http.get(
            "/v3/admin/cs/config/listener",
            params={"dataId": data_id, "groupName": group, "accessToken": token},
        )
        return response.raise_for_status().json()["data"]["listenersStatus"]


async def test_get_returns_none_for_a_missing_configuration(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as config:
            item = await config.get("missing", group=group)

    assert item is None


async def test_a_published_configuration_is_read_back(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as config:
            await config.publish("app.yaml", "a: 1", group=group, type="yaml")
            await _until(config, "app.yaml", group, lambda item: item is not None)
            item = await config.get("app.yaml", group=group)
            await config.remove("app.yaml", group=group)

    assert item is not None
    assert (item.data_id, item.group, item.content, item.md5, item.type) == (
        "app.yaml",
        group,
        "a: 1",
        _md5("a: 1"),
        "yaml",
    )


async def test_a_stale_cas_md5_raises_conflict_and_a_current_one_publishes(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as config:
            await config.publish("d", "a", group=group)
            await config.publish("d", "b", group=group, cas_md5=_md5("a"))
            with pytest.raises(ConflictError, match="has changed") as caught:
                await config.publish("d", "c", group=group, cas_md5=_md5("a"))
            item = await _until(config, "d", group, lambda item: item is not None and item.content == "b")
            await config.remove("d", group=group)

    assert item is not None
    assert caught.value.code == 500


async def test_a_cas_publish_creates_a_missing_configuration(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as config:
            await config.publish("d", "a", group=group, cas_md5=_md5("other"))
            item = await _until(config, "d", group, lambda item: item is not None)
            await config.remove("d", group=group)

    assert item is not None
    assert item.content == "a"


async def test_removing_a_missing_configuration_succeeds(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as config:
            await config.remove("missing", group=group)


async def test_watch_follows_publishes_and_the_removal(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    seen: list[str | None] = []

    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as config, config.watch("d", group=group) as values:
            seen.append(None if (item := await anext(values)) is None else item.content)
            for content in ("a", "b", None):
                if content is None:
                    await config.remove("d", group=group)
                else:
                    await config.publish("d", content, group=group)
                item = await anext(values)
                seen.append(None if item is None else item.content)

    assert seen == [None, "a", "b", None]


async def test_the_last_watch_leaving_normally_stops_the_listen_on_the_server(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as config:
            await config.publish("d", "a", group=group)
            await _until(config, "d", group, lambda item: item is not None)
            async with config.watch("d", group=group), config.watch("d", group=group):
                while not (during := await _listeners(nacos_server, "d", group)):
                    await anyio.sleep(0.1)
            after = await _listeners(nacos_server, "d", group)
            await config.remove("d", group=group)

    assert list(during.values()) == [_md5("a")]
    assert after == {}


async def test_a_configuration_that_the_server_refuses_to_listen_to_keeps_no_other_watch_from_its_listen(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    """The server refuses a batch listen for one data id that it does not accept, here one of other letters."""
    refused = "配置"
    storage = MemoryStorage()

    async def held() -> dict[str, str]:
        return await _listeners(nacos_server, "d", group)

    with anyio.fail_after(60):
        async with (
            TcpProxy(nacos_server.address.host, nacos_server.address.port + 1000) as proxy,
            ConfigClient(
                servers=[str(nacos_server.address)],
                auth=credentials,
                timeout=10,
                storage=storage,
                backoff=Backoff(initial=0.1, maximum=0.5),
                grpc_port_offset=proxy.port - nacos_server.address.port,
            ) as config,
        ):
            # Failover data lets the watch of the refused key start, so the client keeps wanting it listened to.
            storage.failover[StorageKey(module="config", namespace="", group=group, name=refused)] = b"local"
            await config.publish("d", "a", group=group)
            await _until(config, "d", group, lambda item: item is not None)
            async with config.watch(refused, group=group) as local, config.watch("d", group=group):
                first = await anext(local)
                while not await held():
                    await anyio.sleep(0.1)
                proxy.cut()
                while await held():
                    await anyio.sleep(0.1)
                proxy.restore()
                # The next connection is sent both keys together, and listens to the one that the server accepts.
                while not (again := await held()):
                    await anyio.sleep(0.1)
            await config.remove("d", group=group)

    assert (first is not None and first.content, list(again.values())) == ("local", [_md5("a")])


async def test_a_cancelled_watch_is_unlistened_in_the_background(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as config:
            with anyio.CancelScope() as scope:
                async with config.watch("d", group=group):
                    while not await _listeners(nacos_server, "d", group):
                        await anyio.sleep(0.1)
                    scope.cancel()
            while await _listeners(nacos_server, "d", group):
                await anyio.sleep(0.1)


async def test_the_failover_file_wins_for_get_and_watch_and_its_edits_reach_the_watch(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str, tmp_path: Path
) -> None:
    failover = tmp_path / "failover" / "public" / "config" / group / "d"
    failover.parent.mkdir(parents=True)
    failover.write_text("local")

    with anyio.fail_after(30):
        async with _client(nacos_server, credentials, storage=FileStorage(tmp_path)) as config:
            await config.publish("d", "server", group=group)
            got = await config.get("d", group=group)
            async with config.watch("d", group=group) as values:
                watched = await anext(values)
                failover.write_text("edited")
                edited = await anext(values)
                failover.unlink()
                restored = await anext(values)
            await config.remove("d", group=group)

    assert (got, watched) == (_failover(group, "local"), _failover(group, "local"))
    assert edited == _failover(group, "edited")
    assert restored is not None
    assert (restored.content, restored.md5) == ("server", _md5("server"))


async def test_fuzzy_watch_reports_matching_keys_as_they_come_and_go(
    nacos_server: NacosServer, credentials: PasswordAuth | None, group: str
) -> None:
    if nacos_server.version == 2:
        with anyio.fail_after(20):
            async with _client(nacos_server, credentials) as config:
                with pytest.raises(UnsupportedError, match="Nacos 3"):
                    async with config.fuzzy_watch("app*", group_pattern=group):
                        pass
        return

    events: list[ConfigKeyEvent] = []
    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as config:
            await config.publish("app1", "a", group=group)
            await config.publish("other", "a", group=group)
            await _until(config, "app1", group, lambda item: item is not None)
            async with config.fuzzy_watch("app*", group_pattern=group) as watched:
                async with config.fuzzy_watch("app*", group_pattern=group) as shared:
                    events.append(await anext(shared))
                events.append(await anext(watched))
                await config.publish("app2", "a", group=group)
                events.append(await anext(watched))
                await config.remove("app1", group=group)
                events.append(await anext(watched))
            for data_id in ("app2", "other"):
                await config.remove(data_id, group=group)

    app1 = ConfigKey(data_id="app1", group=group)
    assert events == [
        ConfigKeyEvent(kind="added", key=app1),
        ConfigKeyEvent(kind="added", key=app1),
        ConfigKeyEvent(kind="added", key=ConfigKey(data_id="app2", group=group)),
        ConfigKeyEvent(kind="removed", key=app1),
    ]


def _failover(group: str, content: str) -> ConfigItem:
    return ConfigItem(data_id="d", group=group, content=content, md5=_md5(content))
