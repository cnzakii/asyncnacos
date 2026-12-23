"""The naming models: service keys, the instances a client registers and reads, how one instance is selected, and
the events of a fuzzy watch."""

import random
from collections.abc import Callable, Sequence
from typing import Annotated, Generic, Literal, TypeVar

import msgspec

__all__ = [
    "DEFAULT_CLUSTER",
    "DEFAULT_GROUP",
    "Balancer",
    "Instance",
    "InstancePredicate",
    "Page",
    "ServiceInfo",
    "ServiceInstance",
    "ServiceKey",
    "ServiceKeyEvent",
    "ServicePattern",
    "is_available",
    "weighted_random",
]

DEFAULT_GROUP = "DEFAULT_GROUP"
"""The group used when you give none."""

DEFAULT_CLUSTER = "DEFAULT"
"""The cluster used when you give none."""

T = TypeVar("T")

# The heartbeat settings an instance may carry in its metadata, in milliseconds, and their defaults.
_HEART_BEAT_INTERVAL = ("preserved.heart.beat.interval", 5000)
_HEART_BEAT_TIMEOUT = ("preserved.heart.beat.timeout", 15000)
_IP_DELETE_TIMEOUT = ("preserved.ip.delete.timeout", 30000)

# The rules of the server, alibaba/nacos@3.3.1:common/src/main/java/com/alibaba/nacos/common/paramcheck/ParamCheckRule.java:38-48
ServiceName = Annotated[str, msgspec.Meta(pattern=r"\A(?!@)(?:(?!@@)[^\u4E00-\u9FA5\s])+\Z", max_length=512)]
"""A service name: not blank, without whitespace, CJK ideographs or `@@`, not starting with `@`, as the server
requires."""

Group = Annotated[str, msgspec.Meta(pattern=r"\A[A-Za-z0-9_.:-]+\Z", max_length=128)]
"""A group: not blank, at most 128 ASCII letters, digits and `_-.:`, as the server requires."""

Cluster = Annotated[str, msgspec.Meta(pattern=r"\A[0-9A-Za-z-]+\Z", max_length=64)]
"""A cluster name: ASCII letters, digits and `-`, as the Nacos client requires."""

ServiceNamePattern = Annotated[
    str, msgspec.Meta(pattern=r"\A(?:\*|\*?(?:(?!@@|>>)[^\s*\u4E00-\u9FA5])+\*?)\Z", max_length=512)
]
"""A pattern of service names: `*`, or a service name without `>>` with `*` before it, after it or both."""

GroupPattern = Annotated[str, msgspec.Meta(pattern=r"\A(?:\*|\*?[A-Za-z0-9_.:-]+\*?)\Z", max_length=128)]
"""A pattern of groups: `*`, or a group with `*` before it, after it or both."""


class ServiceKey(msgspec.Struct, frozen=True, kw_only=True, order=True):
    """The name and group that identify a service in a namespace.

    Attributes:
        service: The service name.
        group: The group.
    """

    service: ServiceName
    group: Group = DEFAULT_GROUP


class ServicePattern(msgspec.Struct, frozen=True, kw_only=True):
    """The services that a fuzzy watch follows.

    Attributes:
        service: The pattern of the service names: exact, `*`, `prefix*`, `*suffix` or `*infix*`.
        group: The pattern of the groups, of the same form.
    """

    service: ServiceNamePattern
    group: GroupPattern = "*"


class Instance(msgspec.Struct, frozen=True, kw_only=True):
    """An instance to register.

    Creating an Instance checks only the heartbeat settings; the client checks the rest. Both raise ValueError.

    Attributes:
        ip: The address that callers connect to: at most 128 characters, no whitespace or Chinese characters.
        port: From 0 to 65535.
        weight: The share of traffic, from 0 to 10000. With 0 it gets none.
        enabled: Whether callers may use the instance.
        cluster: ASCII letters, digits and `-`, at most 64.
        metadata: Your own properties. Nacos reads `preserved.heart.beat.interval` (default 5000),
            `preserved.heart.beat.timeout` (15000) and `preserved.ip.delete.timeout` (30000), in milliseconds. The
            interval must not exceed either timeout.
    """

    ip: Annotated[str, msgspec.Meta(pattern=r"\A[^\s\u4E00-\u9FA5]+\Z", max_length=128)]
    port: Annotated[int, msgspec.Meta(ge=0, le=65535)]
    weight: Annotated[float, msgspec.Meta(ge=0, le=10000)] = 1.0
    enabled: bool = True
    cluster: Cluster = DEFAULT_CLUSTER
    metadata: dict[str, str] = msgspec.field(default_factory=dict)

    def __post_init__(self) -> None:
        interval = _setting(self.metadata, *_HEART_BEAT_INTERVAL)
        if interval > _setting(self.metadata, *_HEART_BEAT_TIMEOUT) or interval > _setting(
            self.metadata, *_IP_DELETE_TIMEOUT
        ):
            raise ValueError(
                "The metadata of an instance must keep the heartbeat interval no greater than the heartbeat "
                "timeout and the IP delete timeout"
            )


class ServiceInstance(msgspec.Struct, frozen=True, kw_only=True):
    """An instance read from the server or from failover data.

    Attributes:
        ip: The address that callers connect to.
        port: The port.
        weight: The share of traffic.
        healthy: Whether the server considers it healthy.
        enabled: Whether callers may use it.
        ephemeral: Whether it is removed when its client disconnects.
        cluster: The cluster.
        service: The service name.
        group: The group.
        instance_id: The id from the server, or empty.
        metadata: The properties it was registered with.
    """

    ip: str
    port: int
    weight: float = 1.0
    healthy: bool = True
    enabled: bool = True
    ephemeral: bool = True
    cluster: str = DEFAULT_CLUSTER
    service: str = ""
    group: str = DEFAULT_GROUP
    instance_id: str = ""
    metadata: dict[str, str] = msgspec.field(default_factory=dict)

    def to_instance(self) -> Instance:
        """Return an `Instance` with the same data, for example to deregister it.

        Raises:
            ValueError: Another client registered heartbeat settings that `Instance` does not allow.
        """
        return Instance(
            ip=self.ip,
            port=self.port,
            weight=self.weight,
            enabled=self.enabled,
            cluster=self.cluster,
            metadata=dict(self.metadata),
        )


InstancePredicate = Callable[[ServiceInstance], bool]
"""Selects the instances for which it returns True."""

Balancer = Callable[[Sequence[ServiceInstance]], ServiceInstance | None]
"""Picks one of the available instances, or returns None. It never gets an empty sequence."""


def is_available(instance: ServiceInstance) -> bool:
    """Return whether callers may be sent to `instance`: it is healthy, enabled and of a positive weight."""
    return instance.healthy and instance.enabled and instance.weight > 0


def weighted_random(instances: Sequence[ServiceInstance]) -> ServiceInstance | None:
    """Pick an instance at random by weight, or return None if no weight is positive. This is the default balancer."""
    weighted = [instance for instance in instances if instance.weight > 0]
    if not weighted:
        return None

    return random.choices(weighted, weights=[instance.weight for instance in weighted])[0]


class ServiceInfo(msgspec.Struct, frozen=True, kw_only=True):
    """The instances of a service at one moment.

    Attributes:
        service: The service name.
        group: The group.
        clusters: The selected clusters. Empty means all.
        instances: The instances.
        checksum: The checksum from the server, or empty.
        last_ref_time: The server time of the data, in milliseconds since the epoch; 0 for local data.
        reach_protection_threshold: Whether the server also returned unhealthy instances, to protect the callers.
    """

    service: str
    group: str
    clusters: tuple[str, ...] = ()
    instances: tuple[ServiceInstance, ...] = ()
    checksum: str = ""
    last_ref_time: int = 0
    reach_protection_threshold: bool = False

    @property
    def key(self) -> ServiceKey:
        """The key of the service."""
        return ServiceKey(service=self.service, group=self.group)

    def select_one(self, *, balancer: Balancer = weighted_random) -> ServiceInstance | None:
        """Pick one healthy, enabled instance with a positive weight, or return None.

        Args:
            balancer: Picks one of these instances; by default at random, by weight.
        """
        available = [instance for instance in self.instances if is_available(instance)]
        return balancer(available) if available else None


class Page(msgspec.Struct, Generic[T], frozen=True, kw_only=True):
    """One page of a list.

    Attributes:
        items: The items of the page.
        total: The number of items on all pages.
    """

    items: tuple[T, ...]
    total: int


class ServiceKeyEvent(msgspec.Struct, frozen=True, kw_only=True):
    """A service started or stopped matching a fuzzy watch.

    Attributes:
        kind: `added` or `removed`.
        key: The service.
    """

    kind: Literal["added", "removed"]
    key: ServiceKey


def _setting(metadata: dict[str, str], name: str, default: int) -> int:
    value = metadata.get(name, "")
    return int(value) if value.isascii() and value.isdigit() else default
