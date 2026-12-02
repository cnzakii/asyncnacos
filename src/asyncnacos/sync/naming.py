"""SyncNamingClient, the blocking client of the Nacos naming service."""

from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager
from types import TracebackType
from typing import Self

from asyncnacos import naming
from asyncnacos.core.args import ClientArgs, Unpack
from asyncnacos.naming import (
    DEFAULT_GROUP,
    Balancer,
    Instance,
    InstancePredicate,
    Page,
    ServiceInfo,
    ServiceInstance,
    ServiceKey,
    ServiceKeyEvent,
    weighted_random,
)

from .portal import Portal

__all__ = ["SyncNamingClient"]


class SyncNamingClient:
    """A blocking client of the Nacos naming service, open while its `with` block runs.

    It runs an `asyncnacos.naming.NamingClient` on an event loop in a thread of its own, which entering starts and
    leaving stops; see that class for what entering and leaving do, and its methods for what these do. Each
    method blocks until its async counterpart returns. The methods may be called from several threads at once;
    called outside the block, or from a thread that runs an event loop, they raise RuntimeError.
    """

    def __init__(self, **kwargs: Unpack[ClientArgs]) -> None:
        """Validate the arguments; nothing starts until the client is entered.

        Args:
            **kwargs: The arguments every client takes; see `ClientArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range.
        """
        self._client = naming.NamingClient(**kwargs)
        self._portal = Portal(self._client, name="SyncNamingClient")

    def __enter__(self) -> Self:
        """Start the event loop thread, connect and start the background work.

        Raises:
            UnavailableError: No server was ready within the timeout.
            AuthError: The server refused the credentials.
            ServerError: The login failed otherwise.
            RuntimeError: The client is open already, or the calling thread runs an event loop.
        """
        self._portal.__enter__()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self._portal.__exit__(exc_type, exc, traceback)

    @property
    def subscriptions(self) -> list[ServiceKey]:
        """The services that at least one `subscribe` block follows, sorted."""
        return self._portal.run(lambda: self._client.subscriptions)

    def register(self, service: str, *instances: Instance, group: str = DEFAULT_GROUP) -> AbstractContextManager[None]:
        """Keep ephemeral instances of a service registered while the context is open.

        See `asyncnacos.naming.NamingClient.register`.
        """
        return self._portal.enter(self._client.register, service, *instances, group=group)

    def register_persistent(self, service: str, instance: Instance, *, group: str = DEFAULT_GROUP) -> None:
        """Register a persistent instance; see `asyncnacos.naming.NamingClient.register_persistent`."""
        self._portal.call(self._client.register_persistent, service, instance, group=group)

    def deregister_persistent(self, service: str, instance: Instance, *, group: str = DEFAULT_GROUP) -> None:
        """Deregister a persistent instance; see `asyncnacos.naming.NamingClient.deregister_persistent`."""
        self._portal.call(self._client.deregister_persistent, service, instance, group=group)

    def list_instances(
        self,
        service: str,
        *,
        group: str = DEFAULT_GROUP,
        clusters: Sequence[str] = (),
        healthy_only: bool = False,
        where: InstancePredicate | None = None,
    ) -> list[ServiceInstance]:
        """Return the instances of a service, asking the server unless `subscribe` follows it.

        See `asyncnacos.naming.NamingClient.list_instances`; `where` runs in the thread of the event loop.
        """
        return self._portal.call(
            self._client.list_instances, service, group=group, clusters=clusters, healthy_only=healthy_only, where=where
        )

    def select_one(
        self,
        service: str,
        *,
        group: str = DEFAULT_GROUP,
        clusters: Sequence[str] = (),
        where: InstancePredicate | None = None,
        balancer: Balancer = weighted_random,
    ) -> ServiceInstance | None:
        """Pick one available instance, or None, asking the server unless `subscribe` follows the service.

        See `asyncnacos.naming.NamingClient.select_one`; `where` and `balancer` run in the thread of the event loop.
        """
        return self._portal.call(
            self._client.select_one, service, group=group, clusters=clusters, where=where, balancer=balancer
        )

    def subscribe(
        self,
        service: str,
        *,
        group: str = DEFAULT_GROUP,
        clusters: Sequence[str] = (),
        where: InstancePredicate | None = None,
    ) -> AbstractContextManager[Iterator[ServiceInfo]]:
        """Follow the instances of a service while the context is open.

        See `asyncnacos.naming.NamingClient.subscribe`. The context yields a plain iterator, and `where` runs in the
        thread of the event loop. The iteration ends when the client closes.
        """
        return self._portal.iterate(self._client.subscribe, service, group=group, clusters=clusters, where=where)

    def list_services(self, *, group: str = DEFAULT_GROUP, page: int = 1, size: int = 100) -> Page[str]:
        """Return one page of the names of the services of a group.

        See `asyncnacos.naming.NamingClient.list_services`.
        """
        return self._portal.call(self._client.list_services, group=group, page=page, size=size)

    def fuzzy_watch(
        self, service_pattern: str, *, group_pattern: str = "*"
    ) -> AbstractContextManager[Iterator[ServiceKeyEvent]]:
        """Follow which services match the patterns; see `asyncnacos.naming.NamingClient.fuzzy_watch`.

        The context yields a plain iterator. The iteration ends when the client closes.
        """
        return self._portal.iterate(self._client.fuzzy_watch, service_pattern, group_pattern=group_pattern)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"
