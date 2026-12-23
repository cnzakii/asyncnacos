from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from typing import Any

import pytest
from support.fake_nacos import FakeNacos, client_args

from asyncnacos.naming import Instance, ServiceInstance, ServiceKey
from asyncnacos.protocol import Request, Response
from asyncnacos.protocol.messages import naming as wire
from asyncnacos.protocol.messages.connection import HealthCheckRequest
from asyncnacos.sync import SyncNamingClient


def _subscribed(request: wire.SubscribeServiceRequest, headers: Mapping[str, str]) -> Response:
    hosts = [wire.Instance(ip="10.0.0.1", port=1)]
    info = wire.ServiceInfo(name=request.service_name, group_name=request.group_name, hosts=hosts, last_ref_time=1)
    return wire.SubscribeServiceResponse(service_info=info)


def test_breaking_out_of_a_subscription_and_leaving_it_unsubscribes_on_the_server(nacos: FakeNacos) -> None:
    nacos.handle(wire.SubscribeServiceRequest, _subscribed)

    with SyncNamingClient(**client_args(nacos)) as client:
        with client.subscribe("orders") as infos:
            for info in infos:
                first = info
                break
            followed = client.subscriptions
        left = client.subscriptions

    subscribes = [
        item.message.subscribe for item in nacos.received if isinstance(item.message, wire.SubscribeServiceRequest)
    ]
    assert [host.ip for host in first.instances] == ["10.0.0.1"]
    assert (followed, left, subscribes) == ([ServiceKey(service="orders", group="DEFAULT_GROUP")], [], [True, False])


def test_register_keeps_the_instances_registered_while_the_block_runs(nacos: FakeNacos) -> None:
    nacos.handle(wire.InstanceRequest, lambda request, headers: wire.InstanceResponse(type=request.type))

    with SyncNamingClient(**client_args(nacos)) as client:
        with client.register("orders", Instance(ip="10.0.0.1", port=1)):
            during = [item.message.type for item in nacos.received if isinstance(item.message, wire.InstanceRequest)]
        after = [item.message.type for item in nacos.received if isinstance(item.message, wire.InstanceRequest)]

    assert (during, after) == (["registerInstance"], ["registerInstance", "deregisterInstance"])


def test_instances_and_select_one_pass_where_and_the_balancer_on(nacos: FakeNacos) -> None:
    def queried(request: wire.ServiceQueryRequest, headers: Mapping[str, str]) -> Response:
        hosts = [wire.Instance(ip="10.0.0.1", port=port) for port in (1, 2, 3)]
        info = wire.ServiceInfo(name=request.service_name, group_name=request.group_name, hosts=hosts)
        return wire.QueryServiceResponse(service_info=info)

    def last(instances: Sequence[ServiceInstance]) -> ServiceInstance | None:
        return instances[-1]

    nacos.handle(wire.ServiceQueryRequest, queried)

    with SyncNamingClient(**client_args(nacos)) as client:
        listed = client.list_instances("orders", where=lambda instance: instance.port != 3)
        picked = client.select_one("orders", where=lambda instance: instance.port != 3, balancer=last)

    assert ([instance.port for instance in listed], picked and picked.port) == ([1, 2], 2)


def test_reads_pass_the_group_the_clusters_and_what_to_keep_on(nacos: FakeNacos) -> None:
    hosts = [
        wire.Instance(ip="10.0.0.1", port=1, cluster_name="a"),
        wire.Instance(ip="10.0.0.1", port=2, cluster_name="a", healthy=False),
        wire.Instance(ip="10.0.0.1", port=3, cluster_name="a"),
        wire.Instance(ip="10.0.0.1", port=4, cluster_name="b"),
    ]

    def queried(request: wire.ServiceQueryRequest, headers: Mapping[str, str]) -> Response:
        return wire.QueryServiceResponse(service_info=_info(request))

    def subscribed(request: wire.SubscribeServiceRequest, headers: Mapping[str, str]) -> Response:
        return wire.SubscribeServiceResponse(service_info=_info(request))

    def _info(request: wire.ServiceQueryRequest | wire.SubscribeServiceRequest) -> wire.ServiceInfo:
        return wire.ServiceInfo(
            name=request.service_name,
            group_name=request.group_name,
            hosts=hosts if request.group_name == "g" else [],
            last_ref_time=1,
        )

    offered: list[ServiceInstance] = []

    def not_first(instance: ServiceInstance) -> bool:
        return instance.port != 1

    nacos.handle(wire.ServiceQueryRequest, queried)
    nacos.handle(wire.SubscribeServiceRequest, subscribed)

    with SyncNamingClient(**client_args(nacos)) as client:
        healthy = client.list_instances("orders", group="g", clusters=["a"], healthy_only=True)
        picked = client.select_one("orders", group="g", clusters=["a"], where=not_first, balancer=offered.extend)
        with client.subscribe("orders", group="g", clusters=["a"], where=not_first) as infos:
            followed = next(infos)

    assert [instance.port for instance in healthy] == [1, 3]
    assert (picked, [instance.port for instance in offered]) == (None, [3])
    assert [instance.port for instance in followed.instances] == [2, 3]


def _leave(context: AbstractContextManager[object]) -> None:
    with context:
        pass


@pytest.mark.parametrize(
    ("call", "sent", "fields"),
    [
        pytest.param(
            lambda client: _leave(client.register("orders", Instance(ip="10.0.0.1", port=1), group="g")),
            wire.InstanceRequest,
            {"service_name": "orders", "group_name": "g", "type": "registerInstance"},
            id="register",
        ),
        pytest.param(
            lambda client: client.register_persistent("orders", Instance(ip="10.0.0.1", port=1), group="g"),
            wire.PersistentInstanceRequest,
            {"service_name": "orders", "group_name": "g", "type": "registerInstance"},
            id="register-persistent",
        ),
        pytest.param(
            lambda client: client.deregister_persistent("orders", Instance(ip="10.0.0.1", port=1), group="g"),
            wire.PersistentInstanceRequest,
            {"service_name": "orders", "group_name": "g", "type": "deregisterInstance"},
            id="deregister-persistent",
        ),
        pytest.param(
            lambda client: client.list_services(group="g", page=2, size=5),
            wire.ServiceListRequest,
            {"group_name": "g", "page_no": 2, "page_size": 5},
            id="list-services",
        ),
        pytest.param(
            lambda client: _leave(client.fuzzy_watch("ord*", group_pattern="g*")),
            wire.NamingFuzzyWatchRequest,
            {"group_key_pattern": "public>>g*>>ord*"},
            id="fuzzy-watch",
        ),
        pytest.param(lambda client: client.is_healthy(), HealthCheckRequest, {}, id="is-healthy"),
    ],
)
def test_each_method_sends_the_request_of_its_async_counterpart(
    nacos: FakeNacos, call: Callable[[SyncNamingClient], object], sent: type[Request[Any]], fields: dict[str, Any]
) -> None:
    nacos.handle(wire.InstanceRequest, lambda request, headers: wire.InstanceResponse(type=request.type))
    nacos.handle(wire.PersistentInstanceRequest, lambda request, headers: wire.InstanceResponse(type=request.type))
    nacos.handle(wire.ServiceListRequest, lambda request, headers: wire.ServiceListResponse())
    nacos.handle(wire.NamingFuzzyWatchRequest, lambda request, headers: wire.NamingFuzzyWatchResponse())

    with SyncNamingClient(**client_args(nacos)) as client:
        call(client)

    message = next(item.message for item in nacos.received if isinstance(item.message, sent))
    assert {name: getattr(message, name) for name in fields} == fields


def test_repr_names_the_async_client() -> None:
    assert repr(SyncNamingClient(servers=["127.0.0.1"], namespace="dev")) == "SyncNamingClient(namespace='dev')"
