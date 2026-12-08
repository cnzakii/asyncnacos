"""Properties of the naming models: validation, the heartbeat rule, patterns and the choice of one instance."""

import re
from typing import Any

import msgspec
from hypothesis import example, given
from hypothesis import strategies as st

from asyncnacos.naming.models import (
    DEFAULT_GROUP,
    Instance,
    ServiceInfo,
    ServiceInstance,
    ServiceKey,
    ServicePattern,
    is_available,
    weighted_random,
)

_MARKS = "_.:-"
_TEXTS = st.text(
    alphabet=st.one_of(
        st.sampled_from(
            f"aZ09{_MARKS} \n\t*@>/\N{LATIN SMALL LETTER E WITH ACUTE}\N{CJK UNIFIED IDEOGRAPH-4E2D}\N{ARABIC-INDIC DIGIT ZERO}"
        ),
        st.characters(),
    ),
    max_size=8,
)
_HEART_BEAT = ("preserved.heart.beat.interval", "preserved.heart.beat.timeout", "preserved.ip.delete.timeout")
_MILLIS = st.sampled_from(
    ["0", "1", "5000", "15000", "30000", "007", "-1", "1.5", "", " 1", "1\n", "\N{ARABIC-INDIC DIGIT ONE}", "x"]
)


_ASCII = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"


def _is_name(text: str) -> bool:
    return text != "" and len(text) <= 128 and all(char in _ASCII or char in _MARKS for char in text)


def _cjk(char: str) -> bool:
    return "\u4e00" <= char <= "\u9fa5"


def _is_pattern(text: str) -> bool:
    return text == "*" or _is_name(text.removeprefix("*").removesuffix("*"))


def _milliseconds(metadata: dict[str, str], key: str, default: int) -> int:
    value = metadata.get(key)
    return int(value) if value is not None and re.fullmatch("[0-9]+", value) else default


def _accepts(type_: type, **fields: Any) -> bool:
    try:
        msgspec.convert(fields, type_)
    except msgspec.ValidationError:
        return False
    return True


@st.composite
def _metadata(draw: st.DrawFn) -> dict[str, str]:
    keys = draw(st.sets(st.sampled_from([*_HEART_BEAT, "other"])))
    return {key: draw(_MILLIS) for key in keys}


@given(metadata=_metadata())
@example(metadata={_HEART_BEAT[0]: "5000", _HEART_BEAT[1]: "5000"})
@example(metadata={_HEART_BEAT[0]: "30000", _HEART_BEAT[2]: "30000", _HEART_BEAT[1]: "30000"})
@example(metadata={_HEART_BEAT[0]: "5001", _HEART_BEAT[1]: "5000"})
def test_the_heartbeat_interval_may_equal_but_not_exceed_either_timeout(metadata: dict[str, str]) -> None:
    interval = _milliseconds(metadata, _HEART_BEAT[0], 5000)
    expected = interval <= _milliseconds(metadata, _HEART_BEAT[1], 15000) and interval <= _milliseconds(
        metadata, _HEART_BEAT[2], 30000
    )

    assert _accepts(Instance, ip="10.0.0.1", port=80, metadata=metadata) is expected


@given(
    ip=_TEXTS | st.just("x" * 128) | st.just("x" * 129),
    port=st.integers(-3, 65540),
    weight=st.floats(-1, 10001) | st.sampled_from([0.0, 10000.0, float("nan"), float("inf")]),
    cluster=_TEXTS | st.just("c" * 64) | st.just("c" * 65),
    metadata=_metadata(),
)
def test_an_instance_is_valid_exactly_when_it_meets_every_documented_constraint(
    ip: str, port: int, weight: float, cluster: str, metadata: dict[str, str]
) -> None:
    interval = _milliseconds(metadata, _HEART_BEAT[0], 5000)
    heartbeat_ok = interval <= _milliseconds(metadata, _HEART_BEAT[1], 15000) and interval <= _milliseconds(
        metadata, _HEART_BEAT[2], 30000
    )
    expected = (
        (ip != "" and not any(char.isspace() or _cjk(char) for char in ip) and len(ip) <= 128)
        and 0 <= port <= 65535
        and 0 <= weight <= 10000
        and (cluster != "" and re.fullmatch("[0-9A-Za-z-]+", cluster) is not None and len(cluster) <= 64)
        and heartbeat_ok
    )

    assert _accepts(Instance, ip=ip, port=port, weight=weight, cluster=cluster, metadata=metadata) is expected


@given(service=_TEXTS | st.just("s" * 512) | st.just("s" * 513) | st.just("a@b@c"), group=_TEXTS)
def test_a_service_key_is_valid_exactly_when_the_server_would_take_it(service: str, group: str) -> None:
    service_ok = (
        service != ""
        and not any(char.isspace() or _cjk(char) for char in service)
        and "@@" not in service
        and not service.startswith("@")
        and len(service) <= 512
    )

    assert _accepts(ServiceKey, service=service, group=group) is (service_ok and _is_name(group))


@given(service=st.text(alphabet="ab@>", min_size=1, max_size=6), group=_TEXTS)
def test_a_service_key_of_the_marks_of_the_server_is_checked_as_a_whole(service: str, group: str) -> None:
    assert _accepts(ServiceKey, service=service, group=group) is (
        "@@" not in service and not service.startswith("@") and _is_name(group)
    )


@given(service=st.text(alphabet=_ASCII, min_size=1, max_size=5))
def test_the_group_of_a_key_is_the_default_group_unless_given(service: str) -> None:
    assert msgspec.convert({"service": service}, ServiceKey).group == DEFAULT_GROUP


@given(service=_TEXTS | st.just("*" + "s" * 511) | st.just("*" + "s" * 512), group=_TEXTS)
def test_a_pattern_is_valid_exactly_when_it_is_a_name_with_stars_at_its_ends(service: str, group: str) -> None:
    core = service.removeprefix("*").removesuffix("*")
    service_ok = service == "*" or (
        core != ""
        and not any(char.isspace() or char == "*" or _cjk(char) for char in core)
        and "@@" not in core
        and ">>" not in core
        and len(service) <= 512
    )

    assert _accepts(ServicePattern, service=service, group=group) is (service_ok and _is_pattern(group))


_instances = st.builds(
    ServiceInstance,
    ip=st.text(min_size=1, max_size=3),
    port=st.integers(0, 65535),
    weight=st.sampled_from([0.0, 0.5, 1.0, 10.0, 10000.0]) | st.floats(0, 10000),
    healthy=st.booleans(),
    enabled=st.booleans(),
    cluster=st.sampled_from(["DEFAULT", "blue", "green"]),
)


@given(st.lists(_instances, max_size=8))
def test_weighted_random_picks_an_instance_of_positive_weight_and_none_only_when_there_is_none(
    instances: list[ServiceInstance],
) -> None:
    picked = weighted_random(instances)

    candidates = [instance for instance in instances if instance.weight > 0]
    if candidates:
        assert picked in candidates
    else:
        assert picked is None


@given(st.lists(_instances, max_size=8))
def test_select_one_picks_only_an_available_instance_and_none_only_when_there_is_none(
    instances: list[ServiceInstance],
) -> None:
    picked = ServiceInfo(service="s", group="g", instances=tuple(instances)).select_one()

    available = [instance for instance in instances if instance.healthy and instance.enabled and instance.weight > 0]
    if available:
        assert picked in available
    else:
        assert picked is None


@given(st.lists(_instances, max_size=8), st.data())
def test_a_balancer_gets_the_available_instances_in_order_and_is_never_called_without_one(
    instances: list[ServiceInstance], data: st.DataObject
) -> None:
    info = ServiceInfo(service="s", group="g", instances=tuple(instances))
    given_to_balancer: list[list[ServiceInstance]] = []

    def balancer(offered: Any) -> ServiceInstance | None:
        given_to_balancer.append(list(offered))
        index = data.draw(st.integers(-1, len(offered) - 1))
        return None if index < 0 else offered[index]

    picked = info.select_one(balancer=balancer)

    available = [instance for instance in instances if is_available(instance)]
    assert given_to_balancer == ([available] if available else [])
    assert picked is None or picked in available
