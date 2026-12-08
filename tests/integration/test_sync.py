import uuid

import pytest
from support.nacos_server import NacosServer

from asyncnacos.auth import PasswordAuth
from asyncnacos.exceptions import ServerError, UnsupportedError
from asyncnacos.naming import Instance
from asyncnacos.sync import SyncConfigClient, SyncLockClient, SyncNamingClient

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
