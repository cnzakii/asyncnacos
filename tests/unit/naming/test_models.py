from collections.abc import Sequence
from typing import Any

import msgspec
import pytest

from asyncnacos.naming.models import (
    Instance,
    ServiceInfo,
    ServiceInstance,
    ServiceKey,
    ServicePattern,
    weighted_random,
)


@pytest.mark.parametrize(
    ("fields", "match"),
    [
        pytest.param({"ip": ""}, r"\$\.ip", id="empty-ip"),
        pytest.param({"ip": "10.0.0.1 "}, r"\$\.ip", id="ip-with-space"),
        pytest.param({"port": -1}, r"\$\.port", id="negative-port"),
        pytest.param({"port": 65536}, r"\$\.port", id="port-too-high"),
        pytest.param({"weight": -0.5}, r"\$\.weight", id="negative-weight"),
        pytest.param({"weight": 10001}, r"\$\.weight", id="weight-too-high"),
        pytest.param({"cluster": ""}, r"\$\.cluster", id="empty-cluster"),
        pytest.param({"cluster": "a_b"}, r"\$\.cluster", id="cluster-underscore"),
        pytest.param({"cluster": "a.b"}, r"\$\.cluster", id="cluster-dot"),
        pytest.param({"metadata": {"preserved.heart.beat.interval": "20000"}}, "heartbeat interval", id="interval"),
        pytest.param(
            {"metadata": {"preserved.heart.beat.interval": "6000", "preserved.ip.delete.timeout": "5000"}},
            "heartbeat interval",
            id="delete-timeout",
        ),
    ],
)
def test_an_instance_outside_the_constraints_of_the_nacos_client_is_refused(fields: dict[str, Any], match: str) -> None:
    with pytest.raises(msgspec.ValidationError, match=match):
        msgspec.convert({"ip": "10.0.0.1", "port": 8080, **fields}, Instance)


def test_an_instance_within_the_constraints_is_accepted() -> None:
    metadata = {"preserved.heart.beat.interval": "1000", "preserved.heart.beat.timeout": "x"}
    instance = msgspec.convert(
        {"ip": "fe80::1", "port": 0, "weight": 0, "cluster": "blue-2", "metadata": metadata}, Instance
    )

    assert instance == Instance(ip="fe80::1", port=0, weight=0, cluster="blue-2", metadata=metadata)


@pytest.mark.parametrize(
    "service",
    [
        pytest.param("", id="empty"),
        pytest.param("a b", id="space"),
        pytest.param("a@@b", id="grouped"),
        pytest.param("@a", id="leading-at"),
        pytest.param("a" * 513, id="too-long"),
    ],
)
def test_a_service_name_that_the_server_refuses_is_refused(service: str) -> None:
    with pytest.raises(msgspec.ValidationError, match=r"\$\.service"):
        msgspec.convert({"service": service}, ServiceKey)


def test_a_group_outside_letters_digits_and_four_marks_is_refused() -> None:
    with pytest.raises(msgspec.ValidationError, match=r"\$\.group"):
        msgspec.convert({"service": "s", "group": "a/b"}, ServiceKey)


def test_a_pattern_may_hold_stars_but_not_the_separator_of_the_server() -> None:
    accepted = msgspec.convert({"service": "*orders*"}, ServicePattern)

    with pytest.raises(msgspec.ValidationError, match=r"\$\.service"):
        msgspec.convert({"service": "a>>b"}, ServicePattern)
    assert accepted == ServicePattern(service="*orders*", group="*")


def test_a_service_instance_becomes_the_instance_that_registers_it() -> None:
    reported = ServiceInstance(
        ip="10.0.0.1", port=1, weight=2, healthy=False, enabled=False, cluster="blue", metadata={"k": "v"}
    )

    assert reported.to_instance() == Instance(
        ip="10.0.0.1", port=1, weight=2, enabled=False, cluster="blue", metadata={"k": "v"}
    )


@pytest.mark.parametrize("pattern", ["orders", "*", "orders*", "*orders", "*orders*"])
def test_a_pattern_is_exact_or_has_a_star_alone_before_or_after_a_name(pattern: str) -> None:
    assert msgspec.convert({"service": pattern, "group": pattern}, ServicePattern).service == pattern


@pytest.mark.parametrize("pattern", ["a*b", "**", "*a*b*", "a**"])
def test_a_pattern_with_a_star_inside_the_name_is_refused(pattern: str) -> None:
    with pytest.raises(ValueError, match=r"\$\.service"):
        msgspec.convert({"service": pattern}, ServicePattern)
    with pytest.raises(ValueError, match=r"\$\.group"):
        msgspec.convert({"service": "a", "group": pattern}, ServicePattern)


def _instance(port: int, **fields: Any) -> ServiceInstance:
    return ServiceInstance(ip="10.0.0.1", port=port, **fields)


def test_weighted_random_picks_in_proportion_to_the_weight() -> None:
    heavy, light = _instance(1, weight=3), _instance(2)

    picks = [weighted_random([heavy, light]) for _ in range(4000)]
    ports = [pick.port for pick in picks if pick is not None]

    assert (len(ports), set(ports)) == (4000, {1, 2})
    assert 0.7 < ports.count(1) / len(ports) < 0.8


def test_weighted_random_picks_none_of_no_instances() -> None:
    assert weighted_random([]) is None


def test_select_one_gives_the_balancer_only_the_available_instances() -> None:
    available = [_instance(1), _instance(2, weight=2)]
    unavailable = [_instance(3, healthy=False), _instance(4, enabled=False), _instance(5, weight=0)]
    info = ServiceInfo(service="orders", group="g", instances=(unavailable[0], *available, *unavailable[1:]))
    seen: list[Sequence[ServiceInstance]] = []

    def last(instances: Sequence[ServiceInstance]) -> ServiceInstance | None:
        seen.append(instances)
        return instances[-1]

    assert (info.select_one(balancer=last), seen) == (available[1], [available])


def test_select_one_picks_none_without_calling_the_balancer_when_none_is_available() -> None:
    info = ServiceInfo(service="orders", group="g", instances=(_instance(1, healthy=False),))

    def refuse(instances: Sequence[ServiceInstance]) -> ServiceInstance | None:
        raise AssertionError(instances)

    assert info.select_one(balancer=refuse) is None


def test_select_one_picks_by_weight_by_default() -> None:
    info = ServiceInfo(service="orders", group="g", instances=(_instance(1, healthy=False), _instance(2)))

    assert [info.select_one() for _ in range(50)] == [_instance(2)] * 50


def test_weighted_random_never_picks_an_instance_of_zero_weight() -> None:
    zero = ServiceInstance(ip="10.0.0.1", port=1, weight=0.0, service="s", group="g")
    one = ServiceInstance(ip="10.0.0.2", port=1, weight=1.0, service="s", group="g")

    assert weighted_random([zero]) is None
    assert all(weighted_random([zero, one]) is one for _ in range(20))


def test_a_service_names_its_key() -> None:
    assert ServiceInfo(service="orders", group="g").key == ServiceKey(service="orders", group="g")
