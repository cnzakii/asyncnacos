from collections.abc import Mapping, Sequence

import anyio
import pytest
from support.fake_nacos import FakeNacos, client_args
from support.recording_auth import RecordingAuth
from support.tasks import library_tasks

from asyncnacos.naming import Instance, NamingClient, Page, ServiceInstance, ServiceKey, ServiceKeyEvent
from asyncnacos.protocol import Resource, Response
from asyncnacos.protocol.messages import naming as wire
from asyncnacos.protocol.messages.config import ConfigChangeNotifyRequest

pytestmark = pytest.mark.anyio

A = Instance(ip="10.0.0.1", port=1)


def _subscribed(request: wire.SubscribeServiceRequest, headers: Mapping[str, str]) -> Response:
    info = wire.ServiceInfo(name=request.service_name, group_name=request.group_name, last_ref_time=1)
    return wire.SubscribeServiceResponse(service_info=info)


def _queried(request: wire.ServiceQueryRequest, headers: Mapping[str, str]) -> Response:
    hosts = [wire.Instance(ip="10.0.0.1", port=port, healthy=port != 3) for port in (1, 2, 3, 4)]
    info = wire.ServiceInfo(name=request.service_name, group_name=request.group_name, hosts=hosts)
    return wire.QueryServiceResponse(service_info=info)


def test_the_constructor_validates_its_arguments() -> None:
    with pytest.raises(ValueError, match=r"\$\.timeout"):
        NamingClient(servers=["127.0.0.1"], timeout=-1)


async def test_the_entry_points_validate_their_arguments_before_sending(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos)) as naming:
            with pytest.raises(ValueError, match=r"\$\.instances\[1\]\.port"):
                naming.register("orders", A, Instance(ip="10.0.0.2", port=70000))
            with pytest.raises(ValueError, match=r"\$\.instances"):
                naming.register("orders")
            with pytest.raises(ValueError, match=r"\$\.instance\.ip"):
                await naming.register_persistent("orders", Instance(ip="", port=1))
            with pytest.raises(ValueError, match=r"\$\.service"):
                await naming.list_instances("a b")
            with pytest.raises(ValueError, match=r"\$\.clusters\[0\]"):
                naming.subscribe("orders", clusters=["a_b"])
            with pytest.raises(ValueError, match=r"\$\.page"):
                await naming.list_services(page=0)
            with pytest.raises(ValueError, match=r"\$\.group"):
                naming.fuzzy_watch("orders*", group_pattern="a>>b")

    assert [
        name for name in nacos.received_types() if name not in ("ServerCheckRequest", "ConnectionSetupRequest")
    ] == []


async def test_the_client_labels_its_connection_and_answers_a_push_by_updating_the_subscription(
    nacos: FakeNacos,
) -> None:
    nacos.handle(wire.SubscribeServiceRequest, _subscribed)
    pushed = wire.ServiceInfo(
        name="orders",
        group_name="DEFAULT_GROUP",
        hosts=[wire.Instance(ip="10.0.0.1", port=1, service_name="DEFAULT_GROUP@@orders")],
        last_ref_time=2,
    )

    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos)) as naming, naming.subscribe("orders") as infos:
            first = await anext(infos)
            connection = await nacos.connected()
            answer = await connection.push(wire.NotifySubscriberRequest(service_info=pushed))
            second = await anext(infos)

    assert (first.instances, [host.ip for host in second.instances]) == ((), ["10.0.0.1"])
    assert answer == wire.NotifySubscriberResponse(request_id=answer.request_id)
    assert (connection.setup.labels or {}).get("module") == "naming"


async def test_instances_and_select_one_keep_what_where_selects_and_select_one_asks_the_balancer(
    nacos: FakeNacos,
) -> None:
    nacos.handle(wire.ServiceQueryRequest, _queried)
    offered: list[list[int]] = []

    def first(instances: Sequence[ServiceInstance]) -> ServiceInstance | None:
        offered.append([instance.port for instance in instances])
        return instances[0]

    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos)) as naming:
            listed = await naming.list_instances("orders", where=lambda instance: instance.port != 1)
            picked = await naming.select_one("orders", where=lambda instance: instance.port != 1, balancer=first)

    assert ([instance.port for instance in listed], picked and picked.port, offered) == ([2, 3, 4], 2, [[2, 4]])


async def test_healthy_only_keeps_the_instances_that_callers_may_be_sent_to(nacos: FakeNacos) -> None:
    nacos.handle(wire.ServiceQueryRequest, _queried)

    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos)) as naming:
            healthy = await naming.list_instances("orders", healthy_only=True)

    assert [instance.port for instance in healthy] == [1, 2, 4]


async def test_requests_are_signed_for_what_they_act_on(nacos: FakeNacos) -> None:
    nacos.handle(wire.PersistentInstanceRequest, lambda request, headers: wire.InstanceResponse(type=request.type))
    nacos.handle(wire.ServiceQueryRequest, _queried)
    nacos.handle(wire.SubscribeServiceRequest, _subscribed)
    nacos.handle(wire.ServiceListRequest, lambda request, headers: wire.ServiceListResponse())
    auth = RecordingAuth()
    arguments = client_args(nacos, namespace="ns")
    arguments["auth"] = auth

    with anyio.fail_after(5):
        async with NamingClient(**arguments) as naming:
            auth.signed.clear()
            await naming.list_services(group="g")
            await naming.register_persistent("orders", A, group="g")
            await naming.deregister_persistent("orders", A, group="g")
            await naming.list_instances("orders", group="g")
            async with naming.subscribe("orders", group="g"):
                pass

    listing, *others = auth.signed
    assert listing == Resource(module="naming", namespace="ns", group="g")
    # Both changes, the read, the subscription and its end.
    assert others == [Resource(module="naming", namespace="ns", group="g", name="orders")] * 5


async def test_list_services_returns_a_page_of_the_group(nacos: FakeNacos) -> None:
    nacos.handle(
        wire.ServiceListRequest, lambda request, headers: wire.ServiceListResponse(count=3, service_names=["a", "b"])
    )

    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos, namespace="ns")) as naming:
            page = await naming.list_services(group="g", page=2, size=2)

    request = next(item.message for item in nacos.received if isinstance(item.message, wire.ServiceListRequest))
    assert page == Page(items=("a", "b"), total=3)
    assert request == wire.ServiceListRequest(
        request_id=request.request_id, namespace="ns", service_name="", group_name="g", page_no=2, page_size=2
    )


async def test_is_healthy_says_whether_a_server_answers(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos)) as naming:
            healthy = await naming.is_healthy()

    assert healthy


async def test_leaving_normally_ends_the_subscriptions_and_closes_the_connection(nacos: FakeNacos) -> None:
    nacos.handle(wire.SubscribeServiceRequest, _subscribed)
    nacos.handle(wire.InstanceRequest, lambda request, headers: wire.InstanceResponse())

    with anyio.fail_after(5):
        async with (
            NamingClient(**client_args(nacos)) as naming,
            naming.register("orders", A),
            naming.subscribe("orders") as infos,
        ):
            await anext(infos)
            connection = await nacos.connected()
            await naming.__aexit__(None, None, None)
            rest = [info async for info in infos]
        tasks = library_tasks()
        # The server sees the end of the stream a moment after the client closed it.
        await connection.closed.wait()

    assert (rest, tasks) == ([], [])


async def test_a_method_outside_the_block_raises_runtime_error(nacos: FakeNacos) -> None:
    naming = NamingClient(**client_args(nacos))
    with pytest.raises(RuntimeError, match="inside its async with block"):
        await naming.list_instances("orders")
    with anyio.fail_after(5):
        async with naming:
            pass

    with pytest.raises(RuntimeError, match="inside its async with block"):
        naming.register("orders", A)


async def test_an_exception_of_the_block_reaches_the_caller_unwrapped(nacos: FakeNacos) -> None:
    with anyio.fail_after(5), pytest.raises(LookupError, match="mine"):
        async with NamingClient(**client_args(nacos)):
            raise LookupError("mine")

    assert library_tasks() == []


async def test_a_cancelled_client_releases_everything_at_once(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        with anyio.CancelScope() as scope:
            async with NamingClient(**client_args(nacos)):
                scope.cancel()
                await anyio.sleep_forever()
        tasks = library_tasks()

    assert tasks == []


async def test_the_client_answers_fuzzy_watch_pushes_and_yields_the_services_they_carry(nacos: FakeNacos) -> None:
    nacos.handle(wire.NamingFuzzyWatchRequest, lambda request, headers: wire.NamingFuzzyWatchResponse())
    added = wire.NamingFuzzyWatchContext(service_key="public@@g@@orders", changed_type="ADD_SERVICE")

    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos)) as naming, naming.fuzzy_watch("ord*") as events:
            connection = await nacos.connected()
            watched = next(
                item.message for item in nacos.received if isinstance(item.message, wire.NamingFuzzyWatchRequest)
            )
            synced = await connection.push(
                wire.NamingFuzzyWatchSyncRequest(
                    group_key_pattern=watched.group_key_pattern, sync_type="FUZZY_WATCH_INIT_NOTIFY", contexts=[added]
                )
            )
            first = await anext(events)
            changed = await connection.push(
                wire.NamingFuzzyWatchChangeNotifyRequest(service_key="public@@g@@orders", changed_type="DELETE_SERVICE")
            )
            second = await anext(events)

    key = ServiceKey(service="orders", group="g")
    assert (first, second) == (ServiceKeyEvent(kind="added", key=key), ServiceKeyEvent(kind="removed", key=key))
    # The Java client answers both pushes with the change notify response.
    assert (synced, changed) == (
        wire.NamingFuzzyWatchChangeNotifyResponse(request_id="push-1"),
        wire.NamingFuzzyWatchChangeNotifyResponse(request_id="push-2"),
    )


async def test_persistent_instances_are_registered_and_deregistered_over_grpc(nacos: FakeNacos) -> None:
    nacos.handle(wire.PersistentInstanceRequest, lambda request, headers: wire.InstanceResponse(type=request.type))
    instance = Instance(ip="10.0.0.1", port=1, weight=2.0, metadata={"zone": "a"})

    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos, namespace="ns")) as naming:
            await naming.register_persistent("orders", instance, group="g")
            await naming.deregister_persistent("orders", instance, group="g")

    sent = [item.message for item in nacos.received if isinstance(item.message, wire.PersistentInstanceRequest)]
    wired = wire.Instance(
        ip="10.0.0.1", port=1, weight=2.0, enabled=True, ephemeral=False, cluster_name="DEFAULT", metadata={"zone": "a"}
    )
    assert [(request.namespace, request.service_name, request.group_name, request.type) for request in sent] == [
        ("ns", "orders", "g", "registerInstance"),
        ("ns", "orders", "g", "deregisterInstance"),
    ]
    assert [request.instance for request in sent] == [wired, wired]


async def test_entering_the_client_while_it_is_open_raises_and_entering_it_after_it_left_reconnects(
    nacos: FakeNacos,
) -> None:
    naming = NamingClient(**client_args(nacos))

    with anyio.fail_after(5):
        async with naming:
            with pytest.raises(RuntimeError, match="NamingClient is already open"):
                async with naming:
                    raise AssertionError
            healthy = await naming.is_healthy()
        async with naming:
            again = await naming.is_healthy()

    assert (healthy, again, len(nacos.connections)) == (True, True, 2)


async def test_a_push_of_another_service_gets_no_answer(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with NamingClient(**client_args(nacos)):
            connection = await nacos.connected()
            with pytest.raises(TimeoutError):
                await connection.push(ConfigChangeNotifyRequest(), timeout=0.2)


def test_repr_names_the_namespace() -> None:
    assert repr(NamingClient(servers=["127.0.0.1"], namespace="dev")) == "NamingClient(namespace='dev')"
