from collections import Counter
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager

import anyio
import msgspec
import pytest
from support.fake_naming import FakeNamingServer
from support.fake_rpc import FakeRpc
from support.helpers import FAST, unanswered
from support.memory_storage import MemoryStorage
from support.tasks import library_tasks, wait_all_tasks_blocked

from asyncnacos.core import reconcile
from asyncnacos.core.local import LocalData
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import AuthError, NacosError, ServerError, UnavailableError
from asyncnacos.naming.models import ServiceInfo, ServiceInstance, ServiceKey
from asyncnacos.naming.subscriptions import Subscriptions, failover_info, local_key, query, select
from asyncnacos.protocol import Response
from asyncnacos.protocol.messages import naming as wire

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_KEY = ServiceKey(service="orders", group="g")
_STORED = local_key("public", _KEY)
_A = wire.Instance(ip="10.0.0.1", port=1, cluster_name="DEFAULT", service_name="g@@orders")
_B = wire.Instance(ip="10.0.0.2", port=2, cluster_name="blue", service_name="g@@orders", healthy=False)


@asynccontextmanager
async def _subscriptions(
    fake: FakeRpc, storage: MemoryStorage | None = None, *, failover_interval: float = 60
) -> AsyncGenerator[Subscriptions]:
    async with (
        fake.open(unanswered) as rpc,
        LocalData[ServiceInfo](storage, type=ServiceInfo, failover=failover_info) as local,
        anyio.create_task_group() as task_group,
    ):
        subscriptions = Subscriptions(
            rpc, local, namespace="public", backoff=FAST, timeout=1.0, failover_interval=failover_interval
        )
        task_group.start_soon(each_session, rpc, subscriptions.serve)
        task_group.start_soon(subscriptions.follow_failover)
        await wait_all_tasks_blocked()
        yield subscriptions
        subscriptions.close()
        task_group.cancel_scope.cancel()


def _host(ip: str, port: int, *, cluster: str = "DEFAULT", healthy: bool = True) -> ServiceInstance:
    return ServiceInstance(ip=ip, port=port, cluster=cluster, healthy=healthy, service="orders", group="g")


def _push(*hosts: wire.Instance, last_ref_time: int) -> wire.NotifySubscriberRequest:
    info = wire.ServiceInfo(name="orders", group_name="g", hosts=list(hosts), last_ref_time=last_ref_time)
    return wire.NotifySubscriberRequest(namespace="public", service_name="orders", group_name="g", service_info=info)


async def _take(infos: AsyncIterator[ServiceInfo], taken: list[ServiceInfo]) -> None:
    taken.append(await anext(infos))


def _ips(info: ServiceInfo) -> list[str]:
    return [host.ip for host in info.instances]


async def test_a_subscription_yields_the_subscribed_value_then_each_pushed_change() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.services[("g", "orders")] = [_A]
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            first = await anext(infos)
            subscriptions.pushed(_push(_A, _B, last_ref_time=2))
            second = await anext(infos)

    assert first == ServiceInfo(service="orders", group="g", instances=(_host("10.0.0.1", 1),), last_ref_time=1)
    assert second.instances == (_host("10.0.0.1", 1), _host("10.0.0.2", 2, cluster="blue", healthy=False))
    assert fake.sent_of(wire.SubscribeServiceRequest)[0] == wire.SubscribeServiceRequest(
        namespace="public", service_name="orders", group_name="g", subscribe=True, clusters=""
    )


async def test_a_subscription_whose_wait_timed_out_yields_the_next_change() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.services[("g", "orders")] = [_A]
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            with anyio.move_on_after(0.05) as waiting:
                await anext(infos)
            subscriptions.pushed(_push(_B, last_ref_time=2))
            changed = await anext(infos)

    assert (waiting.cancelled_caught, _ips(changed)) == (True, ["10.0.0.2"])


async def test_a_push_older_than_the_value_held_is_dropped() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.last_ref_time = 5
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            subscriptions.pushed(_push(_A, last_ref_time=4))
            subscriptions.pushed(_push(_B, last_ref_time=6))
            latest = await anext(infos)

    assert _ips(latest) == ["10.0.0.2"]


async def test_the_stamps_of_a_new_session_are_compared_with_its_own_first_value_alone() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.services[("g", "orders")] = [_A]
    server.last_ref_time = 1_000_000
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            # The client moves to a server whose clock is 5 seconds behind, where another instance serves.
            server.services[("g", "orders")] = [_B]
            server.last_ref_time = 995_000
            fake.connect()
            moved = await anext(infos)
            subscriptions.pushed(_push(last_ref_time=995_100))
            emptied = await anext(infos)
            subscriptions.pushed(_push(_B, last_ref_time=995_050))
            subscriptions.pushed(_push(_A, last_ref_time=995_200))
            latest = await anext(infos)

    assert (_ips(moved), _ips(emptied), _ips(latest)) == (["10.0.0.2"], [], ["10.0.0.1"])


async def test_a_push_that_beats_the_subscribe_response_is_kept() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.held = anyio.Event()
    fake.connect()
    got: list[ServiceInfo] = []

    async def subscribe(subscriptions: Subscriptions) -> None:
        async with subscriptions.subscribe(_KEY, (), None) as infos:
            got.append(await anext(infos))

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, anyio.create_task_group() as task_group:
            task_group.start_soon(subscribe, subscriptions)
            await fake.requested(wire.SubscribeServiceRequest)
            subscriptions.pushed(_push(_A, last_ref_time=2))
            server.held.set()

    assert [_ips(info) for info in got] == [["10.0.0.1"]]


async def test_a_push_never_waits_for_the_disk() -> None:
    fake = FakeRpc()
    FakeNamingServer(fake)
    storage = MemoryStorage()
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake, storage) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            storage.hold = anyio.Event()
            subscriptions.pushed(_push(_A, last_ref_time=2))
            pushed = await anext(infos)
            await wait_all_tasks_blocked()
            saving = msgspec.json.decode(storage.saved[-1][1], type=ServiceInfo)
            storage.hold.set()

    assert (_ips(pushed), _ips(saving)) == (["10.0.0.1"], ["10.0.0.1"])


async def test_a_value_that_differs_only_in_its_server_stamp_is_not_saved_again() -> None:
    fake = FakeRpc()
    FakeNamingServer(fake)
    storage = MemoryStorage()
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake, storage) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            # The server stamps every answer and push with its current time, as each resync gets.
            for stamp in (2, 3, 4):
                subscriptions.pushed(_push(_A, last_ref_time=stamp))
                await wait_all_tasks_blocked()

    assert [_ips(msgspec.json.decode(data, type=ServiceInfo)) for _, data in storage.saved] == [[], ["10.0.0.1"]]


async def test_subscriptions_of_one_service_share_one_subscription_and_the_last_exit_unsubscribes() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions:
            async with subscriptions.subscribe(_KEY, (), None), subscriptions.subscribe(_KEY, ("blue",), None):
                during = (subscriptions.keys, server.subscribed["session-1"].copy())
            after = (subscriptions.keys, server.subscribed["session-1"])

    assert during == ([_KEY], {("g", "orders")})
    assert after == ([], set())
    assert [request.subscribe for request in fake.sent_of(wire.SubscribeServiceRequest)] == [True, False]


async def test_a_cancelled_subscription_is_unsubscribed_in_the_background() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions:
            with anyio.CancelScope() as scope:
                async with subscriptions.subscribe(_KEY, (), None):
                    scope.cancel()
                    await anyio.sleep_forever()
            await fake.requested(wire.SubscribeServiceRequest, 2)
            await wait_all_tasks_blocked()
            after = server.subscribed["session-1"]

    assert after == set()


async def test_an_unsubscription_that_the_server_applies_after_a_new_subscription_is_corrected_by_the_resync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(reconcile, "RESYNC", 0.05)
    fake = FakeRpc(timeout=0.05)
    server = FakeNamingServer(fake)
    fake.connect()
    lost: list[wire.SubscribeServiceRequest] = []
    unsubscribed_late, corrected = anyio.Event(), anyio.Event()

    async def subscribe(request: wire.SubscribeServiceRequest) -> Response | NacosError:
        if not request.subscribe and not lost:
            # The server takes longer to unsubscribe than the client waits for it.
            lost.append(request)
            await anyio.sleep_forever()
        response = await server._subscribe(request)
        if request.subscribe and unsubscribed_late.is_set():
            corrected.set()
        elif request.subscribe and lost:
            # The first subscription after the lost request: the server now gets to that request.
            await server._subscribe(lost[0])
            unsubscribed_late.set()
        return response

    fake.answer(wire.SubscribeServiceRequest, subscribe)

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions:
            async with subscriptions.subscribe(_KEY, (), None):
                pass
            # The lost unsubscription, then the one of the reconciler, which the server applies.
            await fake.requested(wire.SubscribeServiceRequest, 3)
            await wait_all_tasks_blocked()
            async with subscriptions.subscribe(_KEY, (), None):
                without_pushes = server.subscribed["session-1"].copy()
                await corrected.wait()
                after = server.subscribed["session-1"].copy()

    assert (without_pushes, after) == (set(), {("g", "orders")})


async def test_a_new_session_subscribes_again_and_takes_the_value() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            server.services[("g", "orders")] = [_A]
            server.last_ref_time = 2
            fake.connect()
            replayed = await anext(infos)
            subscribed = server.subscribed["session-2"].copy()

    assert (_ips(replayed), subscribed) == (["10.0.0.1"], {("g", "orders")})


async def test_a_service_the_server_refuses_after_a_reconnection_keeps_no_other_off_the_new_session() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    keys = [ServiceKey(service=f"s{index}", group="g") for index in range(6)]
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, AsyncExitStack() as stack:
            for key in keys:
                await stack.enter_async_context(subscriptions.subscribe(key, (), None))
            server.refusing[("g", "s2")] = AuthError("permission denied", code=403)
            fake.connect()
            # Six subscriptions on each session, then the retries of the refused one.
            await fake.requested(wire.SubscribeServiceRequest, 14)
            subscribed = server.subscribed["session-2"].copy()
            sent = Counter(request.service_name for request in fake.sent_of(wire.SubscribeServiceRequest)[6:])

    assert subscribed == {("g", key.service) for key in keys if key.service != "s2"}
    assert {service: count for service, count in sent.items() if service != "s2"} == dict.fromkeys(
        ["s0", "s1", "s3", "s4", "s5"], 1
    )


async def test_a_subscription_that_ends_while_a_new_session_replays_it_is_not_left_subscribed() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    fake.connect()
    leave = anyio.Event()

    async def subscribe(subscriptions: Subscriptions) -> None:
        async with subscriptions.subscribe(_KEY, (), None):
            await leave.wait()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, anyio.create_task_group() as task_group:
            task_group.start_soon(subscribe, subscriptions)
            await fake.requested(wire.SubscribeServiceRequest)
            server.held = anyio.Event()
            fake.connect()
            await fake.requested(wire.SubscribeServiceRequest, 2)
            leave.set()
            await wait_all_tasks_blocked()
            server.held.set()
            await fake.requested(wire.SubscribeServiceRequest, 3)
            await wait_all_tasks_blocked()
            after = server.subscribed["session-2"]

    assert after == set()


async def test_without_a_server_the_snapshot_stands_in_until_a_session_subscribes() -> None:
    fake = FakeRpc(timeout=0.05)
    server = FakeNamingServer(fake)
    server.services[("g", "orders")] = [_A]
    storage = MemoryStorage()
    saved = ServiceInfo(service="orders", group="g", instances=(_host("10.0.0.9", 9),))
    storage.snapshots[_STORED] = msgspec.json.encode(saved)

    with anyio.fail_after(5):
        async with _subscriptions(fake, storage) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            first = await anext(infos)
            fake.connect()
            second = await anext(infos)

    assert (_ips(first), _ips(second)) == (["10.0.0.9"], ["10.0.0.1"])


async def test_without_a_server_or_a_snapshot_subscribing_raises_unavailable() -> None:
    fake = FakeRpc(timeout=0.05)
    FakeNamingServer(fake)

    with anyio.fail_after(5):
        async with _subscriptions(fake, MemoryStorage()) as subscriptions:
            with pytest.raises(UnavailableError):
                async with subscriptions.subscribe(_KEY, (), None):
                    raise AssertionError("entered")
            keys = subscriptions.keys

    assert keys == []


async def test_a_refused_subscription_raises_server_error() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.failures.append(ServerError("no permission", code=500))
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions:
            with pytest.raises(ServerError, match="no permission"):
                async with subscriptions.subscribe(_KEY, (), None):
                    raise AssertionError("entered")


async def test_the_failover_data_wins_and_its_edits_reach_the_subscription() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.services[("g", "orders")] = [_A]
    storage = MemoryStorage()
    storage.failover[_STORED] = b'[{"ip": "10.0.0.7", "port": 7}]'
    fake.connect()

    with anyio.fail_after(5):
        async with (
            _subscriptions(fake, storage, failover_interval=0.01) as subscriptions,
            subscriptions.subscribe(_KEY, (), None) as infos,
        ):
            first = await anext(infos)
            storage.failover[_STORED] = b'[{"ip": "10.0.0.8", "port": 8}]'
            second = await anext(infos)
            del storage.failover[_STORED]
            third = await anext(infos)

    assert [_ips(first), _ips(second), _ips(third)] == [["10.0.0.7"], ["10.0.0.8"], ["10.0.0.1"]]
    assert first.instances == (_host("10.0.0.7", 7),)


async def test_failover_data_that_is_not_an_array_of_instances_is_ignored() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.services[("g", "orders")] = [_A]
    storage = MemoryStorage()
    storage.failover[_STORED] = b'{"ip": "10.0.0.7"}'
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake, storage) as subscriptions:
            info = await subscriptions.read(_KEY)

    assert _ips(info) == ["10.0.0.1"]


async def test_clusters_and_where_select_the_instances_and_unchanged_selections_are_skipped() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.services[("g", "orders")] = [_A, _B]
    fake.connect()

    with anyio.fail_after(5):
        async with (
            _subscriptions(fake) as subscriptions,
            subscriptions.subscribe(_KEY, ("blue",), lambda host: host.port > 1) as infos,
        ):
            first = await anext(infos)
            taken: list[ServiceInfo] = []
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(lambda: _take(infos, taken))
                await wait_all_tasks_blocked()
                # The waiting reader sees this push, whose selection is unchanged, before the next one.
                subscriptions.pushed(_push(_B, last_ref_time=2))
                await wait_all_tasks_blocked()
                subscriptions.pushed(_push(last_ref_time=3))
            second = taken[0]

    assert (first.clusters, _ips(first), _ips(second)) == (("blue",), ["10.0.0.2"], [])


async def test_read_takes_a_followed_service_from_its_subscription_and_queries_any_other() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    server.services[("g", "orders")] = [_A]
    other = ServiceKey(service="users", group="g")
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None):
            followed = await subscriptions.read(_KEY)
            queried = await subscriptions.read(other)

    assert (_ips(followed), queried) == (["10.0.0.1"], ServiceInfo(service="users", group="g"))
    assert fake.sent_of(wire.ServiceQueryRequest) == [
        wire.ServiceQueryRequest(namespace="public", service_name="users", group_name="g", cluster="")
    ]


async def test_reading_an_unfollowed_service_saves_its_snapshot_only_when_its_instances_change() -> None:
    fake = FakeRpc()
    server = FakeNamingServer(fake)
    storage = MemoryStorage()
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake, storage) as subscriptions:
            for hosts in [[_A], [_A], [_A, _B]]:
                server.services[("g", "orders")] = hosts
                # The server stamps every answer anew.
                server.last_ref_time += 1
                await subscriptions.read(_KEY)
                await wait_all_tasks_blocked()

    assert [len(msgspec.json.decode(data, type=ServiceInfo).instances) for _, data in storage.saved] == [1, 2]


async def test_read_falls_back_to_the_snapshot_on_a_server_failure_but_not_on_a_refused_permission() -> None:
    fake = FakeRpc(timeout=0.05)
    storage = MemoryStorage()
    saved = ServiceInfo(service="orders", group="g", instances=(_host("10.0.0.9", 9),))
    storage.snapshots[_STORED] = msgspec.json.encode(saved)

    with anyio.fail_after(5):
        async with _subscriptions(fake, storage) as subscriptions:
            offline = await subscriptions.read(_KEY)
            fake.connect()
            fake.answer(wire.ServiceQueryRequest, ServerError("boom", code=500))
            failed = await subscriptions.read(_KEY)
            fake.answer(wire.ServiceQueryRequest, AuthError("denied", code=403))
            with pytest.raises(AuthError, match="denied"):
                await subscriptions.read(_KEY)

    assert (offline, failed) == (saved, saved)


async def test_closing_ends_every_subscription_and_leaves_no_task() -> None:
    fake = FakeRpc()
    FakeNamingServer(fake)
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            subscriptions.close()
            rest = [info async for info in infos]
        tasks = library_tasks()

    assert (rest, tasks) == ([], [])


def test_select_keeps_the_healthy_enabled_instances_of_positive_weight_when_asked() -> None:
    hosts = (
        _host("10.0.0.1", 1),
        _host("10.0.0.2", 2, healthy=False),
        msgspec.structs.replace(_host("10.0.0.3", 3), enabled=False),
        msgspec.structs.replace(_host("10.0.0.4", 4), weight=0),
    )
    info = ServiceInfo(service="orders", group="g", instances=hosts)

    assert _ips(select(info, (), healthy_only=True)) == ["10.0.0.1"]
    assert _ips(select(info, ())) == ["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"]


def test_select_keeps_the_instances_of_the_clusters_that_where_selects() -> None:
    hosts = (_host("10.0.0.1", 1), _host("10.0.0.2", 2, cluster="blue"), _host("10.0.0.3", 3, cluster="blue"))
    info = ServiceInfo(service="orders", group="g", instances=hosts)

    selected = select(info, ("blue",), where=lambda instance: instance.port != 3)

    assert (selected.clusters, _ips(selected)) == (("blue",), ["10.0.0.2"])


@pytest.mark.parametrize(
    "push",
    [
        pytest.param(
            wire.NotifySubscriberRequest(
                service_info=wire.ServiceInfo(name="g@@orders", hosts=[_A, _B], last_ref_time=2)
            ),
            id="grouped-name",
        ),
        pytest.param(
            wire.NotifySubscriberRequest(
                service_name="orders", group_name="g", service_info=wire.ServiceInfo(hosts=[_A, _B], last_ref_time=2)
            ),
            id="named-by-the-request",
        ),
    ],
)
async def test_a_push_names_its_service_by_a_grouped_name_or_by_the_request(
    push: wire.NotifySubscriberRequest,
) -> None:
    fake = FakeRpc()
    FakeNamingServer(fake).services[("g", "orders")] = [_A]
    fake.connect()

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            subscriptions.pushed(push)
            pushed = await anext(infos)

    assert _ips(pushed) == ["10.0.0.1", "10.0.0.2"]


async def test_a_push_without_a_service_or_of_an_unfollowed_one_is_ignored() -> None:
    fake = FakeRpc()
    FakeNamingServer(fake).services[("g", "orders")] = [_A]
    fake.connect()
    unnamed = wire.ServiceInfo(hosts=[_B], last_ref_time=2)
    other = wire.ServiceInfo(name="users", group_name="g", hosts=[_B], last_ref_time=2)

    with anyio.fail_after(5):
        async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_KEY, (), None) as infos:
            await anext(infos)
            subscriptions.pushed(wire.NotifySubscriberRequest(service_name="orders", group_name="g"))
            subscriptions.pushed(wire.NotifySubscriberRequest(service_info=unnamed))
            subscriptions.pushed(wire.NotifySubscriberRequest(service_info=other))
            subscriptions.pushed(_push(_A, _B, last_ref_time=3))
            pushed = await anext(infos)

    assert (_ips(pushed), pushed.last_ref_time) == (["10.0.0.1", "10.0.0.2"], 3)


async def test_a_query_answered_without_the_service_reads_as_a_service_without_instances() -> None:
    fake = FakeRpc()
    fake.answer(wire.ServiceQueryRequest, lambda request: wire.QueryServiceResponse())
    fake.connect()

    with anyio.fail_after(5):
        async with fake.open(unanswered) as rpc:
            info = await query(rpc, "ns", ServiceKey(service="orders", group="g"))

    assert info == ServiceInfo(service="orders", group="g")
