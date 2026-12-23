"""NamingClient, the client of the Nacos naming service."""

from collections.abc import AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from types import TracebackType
from typing import Annotated, Any, Self

import msgspec

from asyncnacos.core.args import ClientArgs, Settings, Unpack
from asyncnacos.core.local import LocalData
from asyncnacos.core.remote import is_healthy, open_remote
from asyncnacos.core.sessions import each_session
from asyncnacos.protocol import PUBLIC_NAMESPACE, Request, Resource, Response
from asyncnacos.protocol.messages.naming import (
    NamingFuzzyWatchChangeNotifyRequest,
    NamingFuzzyWatchChangeNotifyResponse,
    NamingFuzzyWatchSyncRequest,
    NotifySubscriberRequest,
    NotifySubscriberResponse,
    PersistentInstanceRequest,
    ServiceListRequest,
)
from asyncnacos.transport.rpc import Rpc
from asyncnacos.utils.background import background
from asyncnacos.utils.single import SingleEntry

from .fuzzy import FuzzyWatches
from .models import (
    DEFAULT_GROUP,
    Balancer,
    Cluster,
    Group,
    Instance,
    InstancePredicate,
    Page,
    ServiceInfo,
    ServiceInstance,
    ServiceKey,
    ServiceKeyEvent,
    ServiceName,
    ServicePattern,
    weighted_random,
)
from .registrations import Registrations, to_wire
from .subscriptions import Subscriptions, failover_info, select

__all__ = ["NamingClient"]


class _Selection(msgspec.Struct, frozen=True, kw_only=True):
    service: ServiceName
    group: Group
    clusters: tuple[Cluster, ...] = ()

    @property
    def key(self) -> ServiceKey:
        return ServiceKey(service=self.service, group=self.group)


class _Registration(msgspec.Struct, frozen=True, kw_only=True):
    service: ServiceName
    group: Group
    instances: Annotated[tuple[Instance, ...], msgspec.Meta(min_length=1)]

    @property
    def key(self) -> ServiceKey:
        return ServiceKey(service=self.service, group=self.group)


class _Persistent(msgspec.Struct, frozen=True, kw_only=True):
    service: ServiceName
    group: Group
    instance: Instance


class _Listing(msgspec.Struct, frozen=True, kw_only=True):
    group: Group
    page: Annotated[int, msgspec.Meta(ge=1)]
    size: Annotated[int, msgspec.Meta(ge=1)]


class _Open(msgspec.Struct, frozen=True):
    rpc: Rpc
    namespace: str
    registrations: Registrations
    subscriptions: Subscriptions
    fuzzy: FuzzyWatches


class NamingClient:
    """A client for the Nacos naming service: it registers and finds service instances.

    The client works only inside its `async with` block; outside it, methods raise RuntimeError. You can enter it
    again after the block has ended.

    The client reconnects by itself, restores its registrations, subscriptions and watches, and logs background
    errors.

    With a `storage`, a failover file overrides the server. If the server fails, the last snapshot is used, unless
    the server refused the permission.

    Calling Nacos or entering a block can raise UnavailableError, UnansweredError, AuthError or ServerError; see
    `asyncnacos.exceptions`.
    """

    def __init__(self, **kwargs: Unpack[ClientArgs]) -> None:
        """Check the arguments. The client connects when its block starts.

        Args:
            **kwargs: See `ClientArgs`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._settings = Settings.from_args(**kwargs)
        self._entry = SingleEntry("NamingClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect to a server, within the timeout.

        Raises:
            RuntimeError: The client is already open.
        """
        settings = self._settings
        namespace = settings.namespace or PUBLIC_NAMESPACE
        async with AsyncExitStack() as stack:
            stack.enter_context(self._entry)
            stack.callback(setattr, self, "_open", None)
            rpc = await stack.enter_async_context(open_remote("naming", settings, handle=self._handle))
            local = await stack.enter_async_context(
                LocalData[ServiceInfo](settings.storage, type=ServiceInfo, failover=failover_info)
            )
            registrations = Registrations(rpc, namespace=namespace, backoff=settings.backoff, timeout=settings.timeout)
            subscriptions = Subscriptions(
                rpc, local, namespace=namespace, backoff=settings.backoff, timeout=settings.timeout
            )
            fuzzy = FuzzyWatches(rpc, namespace=namespace, backoff=settings.backoff, timeout=settings.timeout)
            self._open = _Open(rpc, namespace, registrations, subscriptions, fuzzy)
            stack.callback(subscriptions.close)
            stack.callback(fuzzy.close)
            await stack.enter_async_context(background(each_session, rpc, registrations.serve))
            await stack.enter_async_context(background(each_session, rpc, subscriptions.serve))
            await stack.enter_async_context(background(each_session, rpc, fuzzy.serve))
            await stack.enter_async_context(background(subscriptions.follow_failover))
            self._stack = stack.pop_all()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self._stack.__aexit__(exc_type, exc, traceback)

    @property
    def subscriptions(self) -> list[ServiceKey]:
        """The services that an open `subscribe` block follows, sorted."""
        return self._opened.subscriptions.keys

    def register(
        self, service: str, *instances: Instance, group: str = DEFAULT_GROUP
    ) -> AbstractAsyncContextManager[None]:
        """Register ephemeral instances of a service while the `async with` block runs.

        They are registered again after a reconnection, and removed when the block ends, also by an exception or a
        cancellation. If entering times out, the registration is undone.

        Blocks of the same service add up: leaving one keeps the instances that another open block registers.
        Instances with the same ip, port and cluster are the same, and the block opened last wins.

        Args:
            service: At most 512 characters, without whitespace, Chinese characters or `@@`, and not starting with
                `@`.
            *instances: At least one instance.
            group: ASCII letters, digits and `_-.:`, at most 128.

        Raises:
            ValueError: An argument is invalid.
            ServerError: The server refused, for example because the service has persistent instances.
        """
        arguments = {"service": service, "group": group, "instances": msgspec.to_builtins(instances)}
        registration = msgspec.convert(arguments, _Registration)
        return self._opened.registrations.register(registration.key, registration.instances)

    async def register_persistent(self, service: str, instance: Instance, *, group: str = DEFAULT_GROUP) -> None:
        """Register an instance that stays on the server until you deregister it.

        Args:
            service: See `register`.
            instance: The instance.
            group: See `register`.

        Raises:
            ValueError: An argument is invalid.
            ServerError: The server refused, for example because the service has ephemeral instances.
        """
        await self._update_persistent(_persistent(service, group, instance), register=True)

    async def deregister_persistent(self, service: str, instance: Instance, *, group: str = DEFAULT_GROUP) -> None:
        """Remove a persistent instance, found by its ip, port and cluster.

        Convert an instance from `list_instances` with `ServiceInstance.to_instance`.

        Raises:
            ValueError: An argument is invalid.
        """
        await self._update_persistent(_persistent(service, group, instance), register=False)

    async def list_instances(
        self,
        service: str,
        *,
        group: str = DEFAULT_GROUP,
        clusters: Sequence[str] = (),
        healthy_only: bool = False,
        where: InstancePredicate | None = None,
    ) -> list[ServiceInstance]:
        """Return the instances of a service, or an empty list if it has none.

        Each call asks the server. While a `subscribe` block follows the service, calls answer from memory instead:
        keep one open if you call this often.

        Args:
            service: See `register`.
            group: See `register`.
            clusters: Only these clusters. Empty means all.
            healthy_only: Only instances that are healthy, enabled and have a positive weight.
            where: Only instances for which this returns True.

        Raises:
            ValueError: `service`, `group` or a cluster is invalid.
        """
        selection = _selection(service, group, clusters)
        info = await self._opened.subscriptions.read(selection.key)
        return list(select(info, selection.clusters, where=where, healthy_only=healthy_only).instances)

    async def select_one(
        self,
        service: str,
        *,
        group: str = DEFAULT_GROUP,
        clusters: Sequence[str] = (),
        where: InstancePredicate | None = None,
        balancer: Balancer = weighted_random,
    ) -> ServiceInstance | None:
        """Pick one healthy, enabled instance with a positive weight, or return None.

        Like `list_instances`, this answers from memory while a `subscribe` block follows the service.

        Args:
            service: See `register`.
            group: See `register`.
            clusters: Only these clusters. Empty means all.
            where: Only instances for which this returns True.
            balancer: Picks one of the remaining instances; by default at random, by weight.

        Raises:
            ValueError: `service`, `group` or a cluster is invalid.
        """
        selection = _selection(service, group, clusters)
        info = await self._opened.subscriptions.read(selection.key)
        return select(info, selection.clusters, where=where).select_one(balancer=balancer)

    def subscribe(
        self,
        service: str,
        *,
        group: str = DEFAULT_GROUP,
        clusters: Sequence[str] = (),
        where: InstancePredicate | None = None,
    ) -> AbstractAsyncContextManager[AsyncIterator[ServiceInfo]]:
        """Follow the instances of a service while the `async with` block runs.

        The iterator yields the current instances, which may be none, then the new ones after each change. A slow
        reader skips to the latest value. The iteration ends when the client closes. A timeout around `anext` ends
        only that wait and loses nothing.

        A change to failover data is seen within 5 seconds.

        Args:
            service: See `register`.
            group: See `register`.
            clusters: Only these clusters. Empty means all.
            where: Only instances for which this returns True.

        Raises:
            ValueError: `service`, `group` or a cluster is invalid.
        """
        selection = _selection(service, group, clusters)
        return self._opened.subscriptions.subscribe(selection.key, selection.clusters, where)

    async def list_services(self, *, group: str = DEFAULT_GROUP, page: int = 1, size: int = 100) -> Page[str]:
        """Return one page of the service names in a group.

        Args:
            group: See `register`.
            page: The page, starting at 1.
            size: The number of names per page, at least 1.

        Raises:
            ValueError: An argument is invalid.
        """
        listing = msgspec.convert({"group": group, "page": page, "size": size}, _Listing)
        opened = self._opened
        request = ServiceListRequest(
            namespace=opened.namespace,
            service_name="",
            group_name=listing.group,
            page_no=listing.page,
            page_size=listing.size,
        )
        resource = Resource(module="naming", namespace=opened.namespace, group=listing.group)
        response = await opened.rpc.request(request, resource=resource)
        return Page(items=tuple(response.service_names or ()), total=response.count)

    def fuzzy_watch(
        self, service_pattern: str, *, group_pattern: str = "*"
    ) -> AbstractAsyncContextManager[AsyncIterator[ServiceKeyEvent]]:
        """Follow which services match a pattern while the `async with` block runs.

        Needs Nacos 3. A pattern is an exact name, `*`, `prefix*`, `*suffix` or `*infix*`.

        The iterator yields an `added` event for each current match, then `added` and `removed` events as matches
        change. A slow reader gets only the net change of each service. The iteration ends when the client closes. A
        timeout around `anext` ends only that wait and loses nothing.

        Args:
            service_pattern: The pattern for service names.
            group_pattern: The pattern for groups.

        Raises:
            ValueError: A pattern is invalid.
            UnsupportedError: The server has no fuzzy watch. Also raised while iterating, after a reconnection to
                such a server.
            ServerError: The server refused the watch. Also raised while iterating, for too many patterns or
                matches.
        """
        watched = msgspec.convert({"service": service_pattern, "group": group_pattern}, ServicePattern)
        return self._opened.fuzzy.watch(watched)

    async def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return await is_healthy(self._opened.rpc, "naming")

    def __repr__(self) -> str:
        return f"NamingClient(namespace={self._settings.namespace!r})"

    @property
    def _opened(self) -> _Open:
        if self._open is None:
            raise RuntimeError("NamingClient works only inside its async with block")
        return self._open

    async def _update_persistent(self, persistent: _Persistent, *, register: bool) -> None:
        opened = self._opened
        request = PersistentInstanceRequest(
            namespace=opened.namespace,
            service_name=persistent.service,
            group_name=persistent.group,
            type="registerInstance" if register else "deregisterInstance",
            instance=to_wire(persistent.instance, ephemeral=False),
        )
        resource = Resource(
            module="naming", namespace=opened.namespace, group=persistent.group, name=persistent.service
        )
        await opened.rpc.request(request, resource=resource)

    async def _handle(self, request: Request[Any]) -> Response | None:
        # The server pushes only what the components asked for, so nothing is lost before they exist.
        if (opened := self._open) is None:
            return None
        match request:
            case NotifySubscriberRequest():
                opened.subscriptions.pushed(request)
                return NotifySubscriberResponse()
            case NamingFuzzyWatchSyncRequest():
                opened.fuzzy.synced(request)
                return NamingFuzzyWatchChangeNotifyResponse()
            case NamingFuzzyWatchChangeNotifyRequest():
                opened.fuzzy.changed(request)
                return NamingFuzzyWatchChangeNotifyResponse()
        return None


def _selection(service: str, group: str, clusters: Sequence[str]) -> _Selection:
    return msgspec.convert({"service": service, "group": group, "clusters": clusters}, _Selection)


def _persistent(service: str, group: str, instance: Instance) -> _Persistent:
    arguments = {"service": service, "group": group, "instance": msgspec.to_builtins(instance)}
    return msgspec.convert(arguments, _Persistent)
