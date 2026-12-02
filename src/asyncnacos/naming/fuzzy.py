"""FuzzyWatches, the watches of the services whose names and groups match a pattern."""

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from typing import Any

from asyncnacos.core import fuzzy
from asyncnacos.core.fuzzy import ChangeKind, Matched
from asyncnacos.protocol import Request, Resource
from asyncnacos.protocol.messages.naming import (
    NamingFuzzyWatchChangeNotifyRequest,
    NamingFuzzyWatchRequest,
    NamingFuzzyWatchSyncRequest,
)
from asyncnacos.transport.rpc import Rpc
from asyncnacos.utils.backoff import Backoff

from .models import ServiceKey, ServiceKeyEvent, ServicePattern

__all__ = ["FuzzyWatches"]

_SEPARATOR = "@@"


class _Dialect:
    """The fuzzy watches of services on the wire, whose keys are service keys `namespace@@group@@service`."""

    added = frozenset({"ADD_SERVICE", "INSTANCE_CHANGED"})
    removed = "DELETE_SERVICE"

    def __init__(self, namespace: str) -> None:
        self.resource = Resource(module="naming", namespace=namespace)
        self._namespace = namespace

    def request(self, pattern: str, *, watch_type: str, received: list[str] | None, initializing: bool) -> Request[Any]:
        return NamingFuzzyWatchRequest(
            namespace=self._namespace,
            group_key_pattern=pattern,
            received_group_keys=received,
            watch_type=watch_type,
            initializing=initializing,
        )

    def parse(self, raw: str) -> Matched[ServiceKey] | None:
        parts = raw.split(_SEPARATOR, 2)
        if len(parts) != 3 or not all(parts):
            return None
        return Matched(raw=raw, key=ServiceKey(service=parts[2], group=parts[1]), namespace=parts[0])

    def names(self, key: ServiceKey) -> tuple[str, str]:
        return key.group, key.service

    def event(self, kind: ChangeKind, key: ServiceKey) -> ServiceKeyEvent:
        return ServiceKeyEvent(kind=kind, key=key)


class FuzzyWatches(fuzzy.FuzzyWatches[ServiceKey, ServiceKeyEvent]):
    """The fuzzy watches of services of a client; see `asyncnacos.core.fuzzy.FuzzyWatches`."""

    def __init__(self, rpc: Rpc, *, namespace: str, backoff: Backoff, timeout: float, resync: float = 180.0) -> None:
        """Prepare to watch; nothing is sent until a watch starts.

        Args:
            rpc: The transport.
            namespace: The namespace of the requests, `public` for the public one.
            backoff: The delays between failed watches.
            timeout: Seconds that the end of the last watch of a pattern waits for the server to cancel it.
            resync: Seconds between renewals of every watched pattern.
        """
        super().__init__(
            rpc,
            _Dialect(namespace),
            namespace=namespace,
            action="watch the fuzzy service patterns",
            backoff=backoff,
            timeout=timeout,
            resync=resync,
        )

    def watch(self, watched: ServicePattern) -> AbstractAsyncContextManager[AsyncIterator[ServiceKeyEvent]]:
        """Follow the services matching `watched` while the block runs; see `NamingClient.fuzzy_watch`."""
        return self.watch_pattern(watched.group, watched.service)

    def synced(self, request: NamingFuzzyWatchSyncRequest) -> None:
        """Apply a batch of the services that match a pattern, or the end of its first batches; never waits."""
        changes = [(context.changed_type, context.service_key) for context in request.contexts or ()]
        self.apply_sync(request.group_key_pattern or "", request.sync_type, changes)

    def changed(self, request: NamingFuzzyWatchChangeNotifyRequest) -> None:
        """Apply a service that started or stopped matching to every pattern it matches; never waits."""
        self.apply_change(request.service_key, request.changed_type)
