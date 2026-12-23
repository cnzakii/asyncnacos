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
    """The blocking version of `asyncnacos.naming.NamingClient`, which documents the methods.

    The client works only inside its `with` block. Methods raise RuntimeError outside it, or in a thread that runs
    an event loop. Several threads can use the client at once. Your `where` and `balancer` functions run in the
    event loop thread.
    """

    def __init__(self, **kwargs: Unpack[ClientArgs]) -> None:
        """Check the arguments, which are those of `asyncnacos.naming.NamingClient`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._client = naming.NamingClient(**kwargs)
        self._portal = Portal(self._client, name="SyncNamingClient")

    def __enter__(self) -> Self:
        """Start the event loop thread and connect to a server, within the timeout.

        Raises:
            RuntimeError: The client is already open, or the calling thread runs an event loop.
        """
        self._portal.__enter__()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self._portal.__exit__(exc_type, exc, traceback)

    @property
    def subscriptions(self) -> list[ServiceKey]:
        """The services that an open `subscribe` block follows, sorted."""
        return self._portal.run(lambda: self._client.subscriptions)

    def register(self, service: str, *instances: Instance, group: str = DEFAULT_GROUP) -> AbstractContextManager[None]:
        """Register ephemeral instances while the block runs; see `asyncnacos.naming.NamingClient.register`."""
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
        """Return the instances of a service; see `asyncnacos.naming.NamingClient.list_instances`."""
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
        """Pick one available instance, or return None; see `asyncnacos.naming.NamingClient.select_one`."""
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
        """Follow the instances of a service while the block runs; see `asyncnacos.naming.NamingClient.subscribe`."""
        return self._portal.iterate(self._client.subscribe, service, group=group, clusters=clusters, where=where)

    def list_services(self, *, group: str = DEFAULT_GROUP, page: int = 1, size: int = 100) -> Page[str]:
        """Return one page of the service names of a group; see `asyncnacos.naming.NamingClient.list_services`."""
        return self._portal.call(self._client.list_services, group=group, page=page, size=size)

    def fuzzy_watch(
        self, service_pattern: str, *, group_pattern: str = "*"
    ) -> AbstractContextManager[Iterator[ServiceKeyEvent]]:
        """Follow which services match a pattern; see `asyncnacos.naming.NamingClient.fuzzy_watch`."""
        return self._portal.iterate(self._client.fuzzy_watch, service_pattern, group_pattern=group_pattern)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"
