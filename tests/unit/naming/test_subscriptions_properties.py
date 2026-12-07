"""Properties of the selection of the instances of a service."""

from hypothesis import given
from hypothesis import strategies as st

from asyncnacos.naming.models import ServiceInfo, ServiceInstance
from asyncnacos.naming.subscriptions import select

_CLUSTERS = ["DEFAULT", "blue", "green"]
_instances = st.builds(
    ServiceInstance,
    ip=st.text(min_size=1, max_size=3),
    port=st.integers(0, 65535),
    weight=st.sampled_from([0.0, 1.0, 10.0]),
    healthy=st.booleans(),
    enabled=st.booleans(),
    cluster=st.sampled_from(_CLUSTERS),
)


@given(
    instances=st.lists(_instances, max_size=10),
    clusters=st.lists(st.sampled_from(_CLUSTERS), max_size=3),
    odd_port=st.booleans(),
    healthy_only=st.booleans(),
)
def test_a_selection_keeps_in_order_exactly_the_instances_of_the_clusters_the_predicate_and_the_health_keep(
    instances: list[ServiceInstance], clusters: list[str], odd_port: bool, healthy_only: bool
) -> None:
    info = ServiceInfo(service="s", group="g", instances=tuple(instances), checksum="c")

    selected = select(
        info, clusters, where=(lambda instance: instance.port % 2 == 1) if odd_port else None, healthy_only=healthy_only
    )

    expected = [
        instance
        for instance in instances
        if (instance.cluster in clusters or not clusters)
        and (instance.port % 2 == 1 or not odd_port)
        and (not healthy_only or (instance.healthy and instance.enabled and instance.weight > 0))
    ]
    assert list(selected.instances) == expected
    assert (selected.service, selected.group, selected.checksum, selected.clusters) == ("s", "g", "c", tuple(clusters))


@given(
    instances=st.lists(_instances, max_size=10),
    clusters=st.lists(st.sampled_from(_CLUSTERS), max_size=3),
)
def test_the_instance_chosen_from_a_selection_is_available_and_of_the_clusters(
    instances: list[ServiceInstance], clusters: list[str]
) -> None:
    info = ServiceInfo(service="s", group="g", instances=tuple(instances))

    chosen = select(info, clusters).select_one()

    qualifying = [
        instance
        for instance in instances
        if instance.healthy
        and instance.enabled
        and instance.weight > 0
        and (not clusters or instance.cluster in clusters)
    ]
    assert (chosen is None) is (qualifying == [])
    assert chosen is None or chosen in qualifying
