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
    """A client of the Nacos naming service, open while its `async with` block runs.

    Entering connects to a server and starts the background work: keeping the registered instances, the
    subscriptions and the fuzzy watches on each session, reading the failover data of followed services and
    saving snapshots. Leaving normally ends every subscription and watch, saves pending snapshots and closes the
    connection, with which the server drops the ephemeral instances, subscriptions and watches of the client.
    Leaving by an exception or a cancellation releases everything at once. Background failures are logged and
    retried, never raised into the block.

    Calling a method outside the block raises RuntimeError. One block may be open at a time: entering the client
    while it is open raises RuntimeError, and entering it again after its block has left reconnects.
    """

    def __init__(self, **kwargs: Unpack[ClientArgs]) -> None:
        """Validate the arguments; nothing connects until the client is entered.

        Args:
            **kwargs: The arguments every client takes; see `ClientArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range.
        """
        self._settings = Settings.from_args(**kwargs)
        self._entry = SingleEntry("NamingClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect and start the background work.

        Raises:
            UnavailableError: No server was ready within the timeout.
            AuthError: The server refused the credentials.
            ServerError: The login failed otherwise.
            RuntimeError: The client is open already.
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
        """The services that at least one `subscribe` block follows, sorted."""
        return self._opened.subscriptions.keys

    def register(
        self, service: str, *instances: Instance, group: str = DEFAULT_GROUP
    ) -> AbstractAsyncContextManager[None]:
        """Keep ephemeral instances of a service registered while the context is open.

        Blocks of one service may overlap: the server holds the union of the instances of the open blocks, and
        leaving a block removes only what no other open block registers. An instance is identified by its
        address, port and cluster; of two blocks that describe one instance, the one opened later wins. The
        instances are registered again after each reconnection.

        Entering the block and leaving it normally wait up to the timeout for the server to take the change;
        leaving then leaves the rest to the background. Leaving by an exception or a cancellation leaves the
        change to the background at once.

        Args:
            service: The service name: not blank, without whitespace or `@@`.
            *instances: The instances, at least one.
            group: The group: letters, digits and `_-.:`.

        Raises:
            ValueError: `service`, `group` or an instance is invalid, or no instance is given, on calling.
            UnavailableError: On entering, no server answered within the timeout: as UnansweredError when the
                registration was sent, which is taken back in the background if it reached the server.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server refused the registration, such as for a service of persistent
                instances.
        """
        arguments = {"service": service, "group": group, "instances": msgspec.to_builtins(instances)}
        registration = msgspec.convert(arguments, _Registration)
        return self._opened.registrations.register(registration.key, registration.instances)

    async def register_persistent(self, service: str, instance: Instance, *, group: str = DEFAULT_GROUP) -> None:
        """Register a persistent instance, which stays on the server until it is deregistered.

        Args:
            service: The service name: not blank, without whitespace or `@@`.
            instance: The instance.
            group: The group: letters, digits and `_-.:`.

        Raises:
            ValueError: `service`, `group` or `instance` is invalid.
            UnavailableError: No server answered.
            AuthError: The server refused the credentials or the permission.
            ServerError: The server refused the registration, such as for a service of ephemeral instances.
        """
        await self._update_persistent(_persistent(service, group, instance), register=True)

    async def deregister_persistent(self, service: str, instance: Instance, *, group: str = DEFAULT_GROUP) -> None:
        """Deregister a persistent instance, such as one of `ServiceInstance.to_instance`.

        Args:
            service: The service name.
            instance: The instance, identified by its address, port and cluster.
            group: The group.

        Raises:
            ValueError: `service`, `group` or `instance` is invalid.
            UnavailableError: No server answered.
            AuthError: The server refused the credentials or the permission.
            ServerError: The server refused the deregistration.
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
        """Return the instances of a service, asking the server each time unless `subscribe` follows it.

        On a hot path, keep a `subscribe` block open on the service: a followed service is read from what its
        subscription holds, without a request. Any other is read from its failover data, else from the server,
        else, when the server fails for any reason but a refused permission, from its snapshot.

        Args:
            service: The service name.
            group: The group.
            clusters: The clusters to select from; empty selects all.
            healthy_only: Return only the healthy, enabled instances of a positive weight.
            where: Selects the instances for which it returns True; None selects all.

        Returns:
            The instances, empty when the service has none.

        Raises:
            ValueError: `service`, `group` or a cluster is invalid.
            UnavailableError: No server answered and the service has no snapshot.
            AuthError: The server refused the permission, whether or not there is a snapshot.
            ServerError: The server answered with another failure and the service has no snapshot.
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
        """Pick one available instance, asking the server each time unless `subscribe` follows the service.

        The instances of `clusters` that `where` selects and that are available (healthy, enabled and of a
        positive weight) go to `balancer`, which picks one; see `ServiceInfo.select_one`. The instances are read as
        `list_instances` reads them, so on a hot path keep a `subscribe` block open on the service and call
        `ServiceInfo.select_one` on what it yields.

        Args:
            service: The service name.
            group: The group.
            clusters: The clusters to select from; empty selects all.
            where: Selects the instances for which it returns True; None selects all.
            balancer: Picks one of the available instances; by default, by weight at random.

        Returns:
            The instance, or None when no instance qualifies or the balancer picks none.

        Raises:
            ValueError: `service`, `group` or a cluster is invalid.
            UnavailableError: No server answered and the service has no snapshot.
            AuthError: The server refused the permission, whether or not there is a snapshot.
            ServerError: The server answered with another failure and the service has no snapshot.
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
        """Follow the instances of a service while the context is open.

        The iterator yields the current selection first, then each selection whose instances differ from the
        last one yielded, an empty one included. A reader that falls behind skips to the latest selection. The
        iteration ends when the client closes. A wait for the next selection that is cancelled, as by a timeout,
        loses nothing, and the iteration goes on.

        Failover data of the service wins over the server, and a change to it is seen within 5 seconds. Once it
        is deleted, the iteration returns to the server value, or keeps the failover value until the server sends
        one. When the server fails on entering, for any reason but a refused permission, the snapshot stands in
        until a subscription succeeds.

        Subscriptions of one service share one subscription on the server, which is made again after each
        reconnection and ended when the last of them leaves normally.

        Args:
            service: The service name.
            group: The group.
            clusters: The clusters to select from; empty selects all.
            where: Selects the instances for which it returns True; None selects all.

        Raises:
            ValueError: `service`, `group` or a cluster is invalid, on calling.
            UnavailableError: On entering, no server answered and the service has no snapshot.
            AuthError: On entering, the server refused the permission, whether or not there is a snapshot.
            ServerError: On entering, the server answered with another failure and the service has no snapshot.
        """
        selection = _selection(service, group, clusters)
        return self._opened.subscriptions.subscribe(selection.key, selection.clusters, where)

    async def list_services(self, *, group: str = DEFAULT_GROUP, page: int = 1, size: int = 100) -> Page[str]:
        """Return one page of the names of the services of a group.

        Args:
            group: The group.
            page: The page, starting at 1.
            size: The number of names per page, at least 1.

        Returns:
            The names of the page and the number of services of the group.

        Raises:
            ValueError: `group`, `page` or `size` is invalid.
            UnavailableError: No server answered.
            AuthError: The server refused the permission.
            ServerError: The server answered with another failure.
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
        """Follow which services of the namespace match the patterns while the context is open.

        Needs Nacos 3. A pattern is exact, `*`, `prefix*`, `*suffix` or `*infix*`. The iterator yields an `added`
        event for each matching service the server reports, then `added` and `removed` events as services start
        and stop matching. A reader that falls behind gets at most one pending event per service, and none for a
        service that came and went meanwhile. The iteration ends when the client closes. A wait for the next
        event that is cancelled, as by a timeout, loses nothing, and the iteration goes on.

        Watches of one pattern share one watch on the server, which is watched again after each reconnection. If
        the client reconnects to a server that cannot keep the watch, the iteration raises; a watch started
        afterwards starts afresh.

        Args:
            service_pattern: The pattern of the service names.
            group_pattern: The pattern of the groups; `*` matches every group.

        Raises:
            ValueError: A pattern is invalid, on calling.
            UnsupportedError: On entering, the server has no fuzzy watch; while iterating, the client
                reconnected to such a server.
            UnavailableError: On entering, no server answered.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server refused the watch, such as for too many patterns; while
                iterating, it refused it again after a reconnection.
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
