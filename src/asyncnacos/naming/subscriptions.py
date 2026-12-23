"""Subscriptions, the services that subscriptions follow, and the reads and filters of service instances."""

import logging
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from functools import partial
from typing import NoReturn

import msgspec

from asyncnacos.core.failover import Followed, close_all, follow_failover, server_value
from asyncnacos.core.local import LocalData
from asyncnacos.core.shared import SharedEntries
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages import naming as wire
from asyncnacos.storage.base import StorageKey
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Derived

from .models import (
    DEFAULT_CLUSTER,
    DEFAULT_GROUP,
    InstancePredicate,
    ServiceInfo,
    ServiceInstance,
    ServiceKey,
    is_available,
)

__all__ = ["Subscriptions", "failover_info", "local_key", "query", "select"]

_logger = logging.getLogger(__name__)

_GROUPED = "@@"


def local_key(namespace: str, key: ServiceKey) -> StorageKey:
    """Return the key that the local copies of a service are kept under."""
    return StorageKey(module="naming", namespace=namespace, group=key.group, name=key.service)


def failover_info(key: StorageKey, data: bytes) -> ServiceInfo | None:
    """Return the service that failover data describes, or None if the data is invalid.

    The data is a JSON array of instances. Each instance needs `ip` and `port`; the other fields of ServiceInstance
    are optional. The service and group come from the key.
    """
    try:
        instances = msgspec.json.decode(data, type=tuple[ServiceInstance, ...])
    except msgspec.DecodeError as exc:
        _logger.warning("The failover data of %s is not a JSON array of instances; ignoring it: %s", key, exc)
        return None
    instances = tuple(msgspec.structs.replace(each, service=key.name, group=key.group) for each in instances)
    return ServiceInfo(service=key.name, group=key.group, instances=instances)


def service_info(key: ServiceKey, info: wire.ServiceInfo | None) -> ServiceInfo:
    """Return a service as the server sent it, with every instance named after `key`."""
    if info is None:
        return ServiceInfo(service=key.service, group=key.group)

    instances = tuple(
        ServiceInstance(
            ip=host.ip or "",
            port=host.port,
            weight=host.weight,
            healthy=host.healthy,
            enabled=host.enabled,
            ephemeral=host.ephemeral,
            cluster=host.cluster_name or DEFAULT_CLUSTER,
            service=key.service,
            group=key.group,
            instance_id=host.instance_id or "",
            metadata=host.metadata,
        )
        for host in info.hosts
    )
    return ServiceInfo(
        service=key.service,
        group=key.group,
        clusters=tuple(cluster for cluster in (info.clusters or "").split(",") if cluster),
        instances=instances,
        checksum=info.checksum,
        last_ref_time=info.last_ref_time,
        reach_protection_threshold=info.reach_protection_threshold,
    )


def select(
    info: ServiceInfo, clusters: Sequence[str], *, where: InstancePredicate | None = None, healthy_only: bool = False
) -> ServiceInfo:
    """Return `info` with only the instances of `clusters` for which `where` returns True.

    Empty `clusters` and a `where` of None keep all. `healthy_only` keeps only the healthy, enabled instances with a
    positive weight.
    """
    instances = tuple(
        instance
        for instance in info.instances
        if (not clusters or instance.cluster in clusters)
        and (not healthy_only or is_available(instance))
        and (where is None or where(instance))
    )
    return msgspec.structs.replace(info, clusters=tuple(clusters), instances=instances)


async def query(rpc: Rpc, namespace: str, key: ServiceKey) -> ServiceInfo:
    """Read every instance of a service from the server, without the `last_ref_time` of the answer.

    Raises:
        UnavailableError: No server answered.
        AuthError: The server refused the permission.
        ServerError: The server answered with another failure.
    """
    request = wire.ServiceQueryRequest(namespace=namespace, service_name=key.service, group_name=key.group, cluster="")
    response = await rpc.request(request, resource=_resource(namespace, key))
    # The server stamps each answer with the time of the query, which would make every answer a new snapshot.
    return msgspec.structs.replace(service_info(key, response.service_info), last_ref_time=0)


def _resource(namespace: str, key: ServiceKey) -> Resource:
    return Resource(module="naming", namespace=namespace, group=key.group, name=key.service)


def _pushed_key(request: wire.NotifySubscriberRequest) -> ServiceKey | None:
    info = request.service_info
    if info is None:
        return None

    name = info.name or request.service_name or ""
    group = info.group_name or request.group_name or ""
    if _GROUPED in name:
        prefix, name = name.split(_GROUPED, 1)
        group = group or prefix
    return ServiceKey(service=name, group=group or DEFAULT_GROUP) if name else None


class _Subscribed(Followed[ServiceInfo]):
    """One followed service, whose value the server and the failover data give, with a snapshot standing in.

    Attributes:
        rebase: Whether the next value of the server is the first of its session, which is taken as it is.
    """

    rebase = True

    def apply(self, info: ServiceInfo) -> ServiceInfo:
        """Take a value of the server unless the session sent a newer one before, and return the value held after.

        Each server stamps its values with its own clock, so the stamps order the values of one session alone.
        """
        server = self.server
        if not self.rebase and server is not None and info.last_ref_time < server.last_ref_time:
            return server
        self.rebase = False
        self.take(info)
        return info


class _Subscribing:
    """The EntryLifecycle of the followed services: subscribed on the server from the first subscription to the last."""

    def __init__(self, rpc: Rpc, local: LocalData[ServiceInfo], *, namespace: str) -> None:
        self._rpc = rpc
        self._local = local
        self._namespace = namespace

    def create(self, key: ServiceKey) -> _Subscribed:
        return _Subscribed(ServiceInfo(service=key.service, group=key.group))

    async def open(self, key: ServiceKey, value: _Subscribed, settled: Callable[[], Awaitable[None]]) -> None:
        stored = local_key(self._namespace, key)
        value.failover = await self._local.failover(stored)
        if value.failover is None:
            info = await self._local.fetch(stored, partial(server_value, value, settled))
            if not value.known:
                value.stand_in = info
        value.publish()

    async def sync(self, session: Session, key: ServiceKey, value: _Subscribed | None) -> None:
        """Subscribe to a followed service again, taking its value, or unsubscribe from it once unfollowed."""
        request = wire.SubscribeServiceRequest(
            namespace=self._namespace,
            service_name=key.service,
            group_name=key.group,
            subscribe=value is not None,
            clusters="",
        )
        response = await self._rpc.request(request, resource=_resource(self._namespace, key), session=session)
        if value is not None:
            held = value.apply(service_info(key, response.service_info))
            self._local.remember(local_key(self._namespace, key), _unstamped(held))


def _unstamped(info: ServiceInfo) -> ServiceInfo:
    """Return `info` without the time the server stamped on it, which changes with every answer, so that a snapshot
    is written only when the service changed, as the official client caches it."""
    return msgspec.structs.replace(info, last_ref_time=0)


class Subscriptions:
    """The followed services of a client.

    Subscriptions of one service share one subscription on the server, whatever clusters they select. The first of
    them makes it and the last ends it. It is made again on each new session and every `RESYNC` seconds; a server
    that still holds it only answers with the value again. Each service has its own request, so one that the server
    refuses does not hold back the others; see Reconciler.

    The value comes from the answer to the subscription and from the pushes of the server. A value with an older
    server time than the one held is dropped. The first value of each session is always taken, because the clocks of
    two servers may differ.

    The failover data of every followed service is read every `failover_interval` seconds and wins over the server
    while it exists. Once it is deleted, the subscriptions go back to the server value, or keep the failover value
    until the server has sent one. If no server can be reached on subscribing, the snapshot is used until one can.
    """

    def __init__(
        self,
        rpc: Rpc,
        local: LocalData[ServiceInfo],
        *,
        namespace: str,
        backoff: Backoff,
        timeout: float,
        failover_interval: float = 5.0,
    ) -> None:
        """Prepare to subscribe; nothing is sent until a subscription starts.

        Args:
            rpc: The transport.
            local: The failover and snapshot data of the services.
            namespace: The namespace of the requests, `public` for the public one.
            backoff: The delays between failed subscriptions in the background.
            timeout: Seconds that the first subscription of a service waits for the server, and the end of the
                last one for the unsubscription.
            failover_interval: Seconds between reads of the failover data of the followed services.
        """
        self._rpc = rpc
        self._local = local
        self._namespace = namespace
        self._failover_interval = failover_interval
        self._shared = SharedEntries(
            _Subscribing(rpc, local, namespace=namespace),
            action="subscribe to the followed services",
            release="unsubscribe from the services",
            backoff=backoff,
            timeout=timeout,
        )

    @property
    def keys(self) -> list[ServiceKey]:
        """The followed services, sorted."""
        return sorted(self._shared)

    @asynccontextmanager
    async def subscribe(
        self, key: ServiceKey, clusters: Sequence[str], where: InstancePredicate | None
    ) -> AsyncGenerator[AsyncIterator[ServiceInfo]]:
        """Follow `key` while the block runs; see `NamingClient.subscribe`."""
        async with self._shared.join(key) as subscribed:
            yield Derived(aiter(subscribed.values), _selections(clusters, where))

    async def read(self, key: ServiceKey) -> ServiceInfo:
        """Return every instance of a service: the value of a followed one, else as `LocalData.read` reads it.

        Raises:
            UnavailableError: No server answered and the service has no snapshot.
            AuthError: The server refused the permission.
            ServerError: The server answered with another failure.
        """
        subscribed = self._shared.get(key)
        if subscribed is not None and subscribed.shown is not None:
            return subscribed.shown
        fetch = partial(query, self._rpc, self._namespace, key)
        return await self._local.read(local_key(self._namespace, key), fetch)

    def pushed(self, request: wire.NotifySubscriberRequest) -> None:
        """Take the value of a followed service that the server pushed; never waits."""
        key = _pushed_key(request)
        subscribed = None if key is None else self._shared.get(key)
        if key is None or subscribed is None:
            return

        held = subscribed.apply(service_info(key, request.service_info))
        self._local.remember(local_key(self._namespace, key), _unstamped(held))

    async def serve(self, session: Session) -> None:
        """Subscribe to the followed services on `session` until cancelled."""
        for subscribed in self._shared.values():
            subscribed.rebase = True
        await self._shared.serve(session)

    async def follow_failover(self) -> NoReturn:
        """Read the failover data of the followed services every `failover_interval` seconds until cancelled."""
        await follow_failover(
            self._local,
            self._shared,
            partial(local_key, self._namespace),
            interval=self._failover_interval,
            action="read the failover data of the followed services",
        )

    def close(self) -> None:
        """End the iteration of every subscription, as the client closes."""
        close_all(self._shared.values())


def _selections(clusters: Sequence[str], where: InstancePredicate | None) -> Callable[[ServiceInfo], list[ServiceInfo]]:
    """The step of a Derived that selects from each ServiceInfo, and drops a selection whose instances did not change."""
    last: ServiceInfo | None = None

    def step(info: ServiceInfo) -> list[ServiceInfo]:
        nonlocal last
        selected = select(info, clusters, where=where)
        if last is not None and selected.instances == last.instances:
            return []
        last = selected
        return [selected]

    return step
