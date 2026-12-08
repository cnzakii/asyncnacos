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
"""The group of a service whose group is not given."""

DEFAULT_CLUSTER = "DEFAULT"
"""The cluster of an instance whose cluster is not given."""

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
    """The identity of a service within the namespace of a client.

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
    """An instance as the client registers it.

    Constructing one directly checks only the heartbeat settings of the metadata, and raises ValueError when they
    break the rule below; the methods of `NamingClient` check every other constraint before sending it and raise
    ValueError naming the field that breaks one.

    Attributes:
        ip: The address callers reach it at; not blank, without whitespace.
        port: The port callers reach it at, from 0 to 65535.
        weight: Its share of traffic relative to the other instances, from 0 to 10000; 0 receives none.
        enabled: Whether callers may choose it.
        cluster: The cluster it belongs to: ASCII letters, digits and `-`.
        metadata: Free-form string properties. The heartbeat settings `preserved.heart.beat.interval`,
            `preserved.heart.beat.timeout` and `preserved.ip.delete.timeout`, in milliseconds, must keep the
            interval no greater than either timeout.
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
    """An instance as the server reports it, or as failover data describes it.

    Attributes:
        ip: The address callers reach it at.
        port: The port callers reach it at.
        weight: Its share of traffic relative to the other instances.
        healthy: Whether the server considers it healthy.
        enabled: Whether callers may choose it.
        ephemeral: Whether it lives with the connection of its registrant rather than on the server.
        cluster: The cluster it belongs to.
        service: The service it belongs to.
        group: The group of that service.
        instance_id: The id the server assigned, or empty.
        metadata: Free-form string properties.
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
        """Return the instance as a client registers it, such as to deregister a persistent instance.

        Raises:
            ValueError: The heartbeat settings in the metadata break the rule that `Instance` checks, as another
                client may have registered them.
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
"""Picks one of the available instances it is given, never an empty sequence, or returns None to pick none."""


def is_available(instance: ServiceInstance) -> bool:
    """Return whether callers may be sent to `instance`: it is healthy, enabled and of a positive weight."""
    return instance.healthy and instance.enabled and instance.weight > 0


def weighted_random(instances: Sequence[ServiceInstance]) -> ServiceInstance | None:
    """Pick one of `instances` with a chance in proportion to its weight, or None when none has a positive weight.

    It is the default Balancer.
    """
    weighted = [instance for instance in instances if instance.weight > 0]
    if not weighted:
        return None

    return random.choices(weighted, weights=[instance.weight for instance in weighted])[0]


class ServiceInfo(msgspec.Struct, frozen=True, kw_only=True):
    """The instances of a service at one moment.

    Attributes:
        service: The service name.
        group: The group.
        clusters: The clusters the instances were selected from, empty for all.
        instances: The instances.
        checksum: The checksum the server gave the instances, or empty.
        last_ref_time: When the server produced the value, in milliseconds since the epoch; 0 for local data.
        reach_protection_threshold: Whether the server returned unhealthy instances to protect the callers.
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
        """Pick one of the available instances with `balancer`, such as for each request to the service.

        Only the healthy, enabled instances of a positive weight reach the balancer, so a balancer need not check
        them, and it is not called when there is none.

        Args:
            balancer: Picks one of the available instances; by default, by weight at random.

        Returns:
            The instance, or None when none is available or the balancer picks none.
        """
        available = [instance for instance in self.instances if is_available(instance)]
        return balancer(available) if available else None


class Page(msgspec.Struct, Generic[T], frozen=True, kw_only=True):
    """One page of a listing.

    Attributes:
        items: The items of the page.
        total: The number of items on all pages.
    """

    items: tuple[T, ...]
    total: int


class ServiceKeyEvent(msgspec.Struct, frozen=True, kw_only=True):
    """A service started or stopped matching a fuzzy watch.

    Attributes:
        kind: `added` when it started matching, `removed` when it stopped.
        key: The service.
    """

    kind: Literal["added", "removed"]
    key: ServiceKey


def _setting(metadata: dict[str, str], name: str, default: int) -> int:
    value = metadata.get(name, "")
    return int(value) if value.isascii() and value.isdigit() else default
