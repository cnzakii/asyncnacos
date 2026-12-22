import time
import uuid
from typing import Any

import pytest
from support.nacos_server import NacosServer, PromptAdmin, read_too_early

from asyncnacos.auth import PasswordAuth
from asyncnacos.exceptions import ServerError, UnsupportedError
from asyncnacos.naming import Instance
from asyncnacos.sync import SyncConfigClient, SyncLockClient, SyncMcpRegistryClient, SyncNamingClient, SyncPromptClient

pytestmark = pytest.mark.nacos


@pytest.fixture
def name() -> str:
    """A group, service or lock name no other test uses."""
    return f"asyncnacos-{uuid.uuid4().hex[:12]}"


def test_config_publishes_reads_and_watches(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with SyncConfigClient(servers=[str(nacos_server.address)], auth=credentials, timeout=10) as config:
        config.publish("d", "a: 1", group=name)
        with config.watch("d", group=name) as values:
            seen = []
            for item in values:
                seen.append(item.content if item else None)
                if seen[-1] == "a: 1":
                    config.publish("d", "a: 2", group=name)
                if seen[-1] == "a: 2":
                    break
        read = config.get("d", group=name)
        config.remove("d", group=name)

    assert (seen[-2:], read.content if read else None) == (["a: 1", "a: 2"], "a: 2")


def test_naming_registers_lists_and_subscribes(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    instance = Instance(ip="10.1.0.1", port=8001)

    with (
        SyncNamingClient(servers=[str(nacos_server.address)], auth=credentials, timeout=10) as naming,
        naming.register(name, instance),
        naming.subscribe(name) as infos,
    ):
        for info in infos:
            if info.instances:
                break
        listed = naming.list_instances(name)

    assert ([(host.ip, host.port) for host in info.instances], [(host.ip, host.port) for host in listed]) == (
        [("10.1.0.1", 8001)],
        [("10.1.0.1", 8001)],
    )


def _publish(mcp: SyncMcpRegistryClient, name: str, *, version: str, tools: list[dict[str, Any]]) -> None:
    """Publish a version and return once the server reads it, which 3.3.1 may fail to for a moment."""
    try:
        mcp.publish(name, version=version, tools=tools)
    except ServerError as exc:
        if not read_too_early(exc):
            raise
    while True:
        try:
            if mcp.get(name, version=version) is not None:
                return
        except ServerError as exc:
            if not read_too_early(exc):
                raise
        time.sleep(0.1)


def test_mcp_publishes_registers_and_reads_on_nacos_3_and_fails_before(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    tool = {"name": "add", "inputSchema": {"type": "object"}}

    with SyncMcpRegistryClient(servers=[str(nacos_server.address)], auth=credentials, timeout=10) as mcp:
        if nacos_server.version == 2:
            with pytest.raises(UnsupportedError):
                mcp.get(name)
            return
        _publish(mcp, name, version="1.0.0", tools=[tool])
        with mcp.register(name, "10.1.0.1", 8001, version="1.0.0"), mcp.subscribe(name) as infos:
            info = next(infos)
            read = mcp.get(name, version="1.0.0")

    assert info is not None
    assert (info, [each.url for each in info.endpoints], info.tools) == (read, ["http://10.1.0.1:8001/mcp"], (tool,))


def test_prompts_are_read_on_nacos_3_2_and_refused_before(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with SyncPromptClient(servers=[str(nacos_server.address)], auth=credentials, timeout=10) as prompts:
        if nacos_server.release < (3, 2):
            with pytest.raises(ServerError) as refused:
                prompts.get(name)
            assert refused.value.code == 302
            return
        PromptAdmin(nacos_server).publish(name, "1.0.0", "Hi")
        read = prompts.get(name)
        with prompts.subscribe(name, version="1.0.0") as updates:
            followed = next(updates)

    assert read is not None
    assert (read.version, read.template, followed) == ("1.0.0", "Hi", read)


def test_lock_excludes_other_owners_on_nacos_3_3_and_fails_before(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    def client() -> SyncLockClient:
        return SyncLockClient(servers=[str(nacos_server.address)], auth=credentials, timeout=10)

    with client() as first, client() as second:
        if nacos_server.release < (3, 3):
            # Nacos 2 has no locks; Nacos 3.0 to 3.2 lack the lock type of 3.3.
            with pytest.raises(UnsupportedError if nacos_server.version == 2 else ServerError), first.lock(name):
                pass
            return
        with first.lock(name, timeout=10) as lease:
            held, refused = lease.held, second.try_acquire(name)
        granted = second.try_acquire(name)
        assert granted is not None
        granted.release()
        acquired = first.acquire(name, timeout=10)
        kept = (acquired.held, second.try_acquire(name))
        acquired.release()

    assert (lease.key, held, lease.held, refused) == (name, True, False, None)
    assert (kept, acquired.held) == ((True, None), False)
