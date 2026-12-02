import uuid
from collections.abc import AsyncIterator, Iterable
from pathlib import Path
from typing import Any

import anyio
import pytest
from support.nacos_server import NacosServer
from support.tcp_proxy import TcpProxy

from asyncnacos.auth import PasswordAuth
from asyncnacos.exceptions import ServerError, UnsupportedError
from asyncnacos.naming import Instance, NamingClient, ServiceInfo, ServiceKey, ServiceKeyEvent
from asyncnacos.storage import FileStorage
from asyncnacos.utils.backoff import Backoff

pytestmark = [pytest.mark.nacos, pytest.mark.anyio]

A = Instance(ip="10.1.0.1", port=8001, metadata={"zone": "a"})
B = Instance(ip="10.1.0.2", port=8002)
C = Instance(ip="10.1.0.3", port=8003, cluster="blue")
# The instance A, as another block describes it.
A2 = Instance(ip=A.ip, port=A.port, metadata={"zone": "b"})
_FAST = Backoff(initial=0.1, maximum=0.5)


@pytest.fixture
def service() -> str:
    """A service name no other test uses."""
    return f"asyncnacos-{uuid.uuid4().hex[:12]}"


def _client(server: NacosServer, credentials: PasswordAuth | None, **options: Any) -> NamingClient:
    return NamingClient(servers=[str(server.address)], auth=credentials, timeout=10, **options)


def _through(proxy: TcpProxy, server: NacosServer, credentials: PasswordAuth | None, **options: Any) -> NamingClient:
    """A client whose gRPC connection goes through `proxy`, while its login goes to the server directly."""
    offset = proxy.port - server.address.port
    return NamingClient(
        servers=[str(server.address)], auth=credentials, grpc_port_offset=offset, backoff=_FAST, **options
    )


def _described(instances: Iterable[Instance]) -> set[tuple[str, int, str, str]]:
    return {(item.ip, item.port, item.cluster, str(sorted(item.metadata.items()))) for item in instances}


async def _until(infos: AsyncIterator[ServiceInfo], *expected: Instance) -> ServiceInfo:
    """Read a subscription until its instances are exactly `expected`, with their metadata."""
    async for info in infos:
        if _described(host.to_instance() for host in info.instances) == _described(expected):
            return info
    raise AssertionError("The subscription ended")


async def test_overlapping_registrations_hold_their_union_on_the_server(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str
) -> None:
    with anyio.fail_after(60):
        async with _client(nacos_server, credentials) as naming, naming.subscribe(service) as infos:
            async with naming.register(service, A):
                await _until(infos, A)
                async with naming.register(service, B, C):
                    await _until(infos, A, B, C)
                    async with naming.register(service, A2):
                        await _until(infos, A2, B, C)
                    await _until(infos, A, B, C)
                await _until(infos, A)
            last = await _until(infos)

    assert last.instances == ()


async def test_a_subscription_reports_plain_names_and_instance_details(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str
) -> None:
    group = f"group-{uuid.uuid4().hex[:8]}"

    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as naming, naming.register(service, A, C, group=group):
            async with naming.subscribe(service, group=group) as infos:
                info = await _until(infos, A, C)
            blue = await naming.list_instances(service, group=group, clusters=["blue"])
            chosen = await naming.select_one(service, group=group)
            page = await naming.list_services(group=group)

    hosts = sorted(info.instances, key=lambda host: host.port)
    assert (info.service, info.group) == (service, group)
    assert [(host.service, host.group, host.cluster, host.ephemeral, host.healthy) for host in hosts] == [
        (service, group, "DEFAULT", True, True),
        (service, group, "blue", True, True),
    ]
    assert [host.ip for host in blue] == [C.ip]
    assert chosen is not None
    assert chosen.ip in {A.ip, C.ip}
    assert (page.items, page.total) == ((service,), 1)


async def test_a_service_holds_either_persistent_or_ephemeral_instances(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str
) -> None:
    other = f"{service}-ephemeral"

    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as naming, naming.subscribe(service) as infos:
            await naming.register_persistent(service, B)
            info = await _until(infos, B)
            with pytest.raises(ServerError):
                async with naming.register(service, A):
                    raise AssertionError("registered")
            async with naming.register(other, A):
                with pytest.raises(ServerError):
                    await naming.register_persistent(other, B)
            await naming.deregister_persistent(service, info.instances[0].to_instance())
            await _until(infos)

    assert [host.ephemeral for host in info.instances] == [False]


async def test_leaving_a_block_and_closing_the_client_remove_the_instances(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str
) -> None:
    with anyio.fail_after(60):
        async with _client(nacos_server, credentials) as observer, observer.subscribe(service) as infos:
            async with _client(nacos_server, credentials) as owner:
                async with owner.register(service, A):
                    await _until(infos, A)
                await _until(infos)
            async with _client(nacos_server, credentials) as owner, owner.register(service, B):
                await _until(infos, B)
                await owner.__aexit__(None, None, None)
                await _until(infos)


async def test_a_cancelled_registration_is_removed_in_the_background(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str
) -> None:
    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as naming, naming.subscribe(service) as infos:
            with anyio.CancelScope() as scope:
                async with naming.register(service, A):
                    await _until(infos, A)
                    scope.cancel()
                    await anyio.sleep_forever()
            await _until(infos)


async def test_after_a_lost_connection_the_registrations_and_subscriptions_return(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str
) -> None:
    followed = f"{service}-followed"

    with anyio.fail_after(90):
        async with (
            TcpProxy(nacos_server.address.host, nacos_server.address.port + 1000) as proxy,
            _client(nacos_server, credentials) as observer,
            _through(proxy, nacos_server, credentials, timeout=10) as owner,
            owner.register(service, A),
            owner.subscribe(followed) as follows,
            observer.subscribe(service) as observed,
        ):
            await _until(observed, A)
            await _until(follows)
            proxy.cut()
            await _until(observed)
            async with observer.register(followed, B):
                proxy.restore()
                await _until(observed, A)
                await _until(follows, B)
                async with observer.register(followed, B, C):
                    await _until(follows, B, C)


async def test_after_a_lost_connection_a_fuzzy_watch_returns(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str
) -> None:
    if nacos_server.version == 2:
        pytest.skip("Fuzzy watches need Nacos 3")

    with anyio.fail_after(90):
        async with (
            TcpProxy(nacos_server.address.host, nacos_server.address.port + 1000) as proxy,
            _client(nacos_server, credentials) as observer,
            _through(proxy, nacos_server, credentials, timeout=10) as owner,
            owner.fuzzy_watch(f"{service}-*") as events,
        ):
            async with observer.register(f"{service}-before", A):
                before = await anext(events)
            # The server forgets the watch with the connection, so only a watch made again sees what follows.
            proxy.cut()
            proxy.restore()
            async with observer.register(f"{service}-after", A):
                after = await anext(events)
                while after.key.service != f"{service}-after":
                    after = await anext(events)

    assert (before.key.service, after) == (
        f"{service}-before",
        ServiceKeyEvent(kind="added", key=ServiceKey(service=f"{service}-after")),
    )


async def test_without_a_server_reads_fall_back_to_the_snapshot(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str, tmp_path: Path
) -> None:
    snapshots = tmp_path / "snapshot"

    with anyio.fail_after(60):
        async with (
            TcpProxy(nacos_server.address.host, nacos_server.address.port + 1000) as proxy,
            _client(nacos_server, credentials) as observer,
            observer.register(service, A, C),
            _through(proxy, nacos_server, credentials, timeout=2, storage=FileStorage(tmp_path)) as owner,
        ):
            online = await owner.list_instances(service)
            while not list(snapshots.rglob("*.json")):
                await anyio.sleep(0.1)
            proxy.cut()
            offline = await owner.list_instances(service, clusters=["blue"])

    assert len(online) == 2
    assert [host.ip for host in offline] == [C.ip]


async def test_the_failover_file_wins_for_reads_and_subscriptions(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str, tmp_path: Path
) -> None:
    failover = tmp_path / "failover" / "public" / "naming" / "DEFAULT_GROUP" / f"{service}.json"
    failover.parent.mkdir(parents=True)
    failover.write_text('[{"ip": "10.9.0.1", "port": 9001, "metadata": {"source": "failover"}}]')
    local = Instance(ip="10.9.0.1", port=9001, metadata={"source": "failover"})

    with anyio.fail_after(60):
        async with (
            _client(nacos_server, credentials, storage=FileStorage(tmp_path)) as naming,
            naming.register(service, A),
        ):
            read = await naming.list_instances(service)
            async with naming.subscribe(service) as infos:
                await _until(infos, local)
                failover.unlink()
                await _until(infos, A)

    assert [(host.ip, host.port, host.service) for host in read] == [("10.9.0.1", 9001, service)]


async def test_fuzzy_watch_reports_services_that_match(
    nacos_server: NacosServer, credentials: PasswordAuth | None, service: str
) -> None:
    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as naming:
            if nacos_server.version == 2:
                with pytest.raises(UnsupportedError, match="Nacos 3"):
                    async with naming.fuzzy_watch(f"{service}*"):
                        raise AssertionError("watching")
                return
            async with naming.fuzzy_watch(f"{service}-*") as events:
                async with naming.register(f"{service}-orders", A):
                    added = await anext(events)
                removed = await anext(events)

    key = ServiceKey(service=f"{service}-orders")
    assert (added, removed) == (ServiceKeyEvent(kind="added", key=key), ServiceKeyEvent(kind="removed", key=key))
