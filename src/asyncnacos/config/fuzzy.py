"""FuzzyWatches, the watches of the configurations whose keys match a pattern."""

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from typing import Any
from urllib.parse import unquote

from asyncnacos.core import fuzzy
from asyncnacos.core.fuzzy import ChangeKind, Matched
from asyncnacos.protocol import Request, Resource
from asyncnacos.protocol.messages.config import (
    ConfigFuzzyWatchChangeNotifyRequest,
    ConfigFuzzyWatchRequest,
    ConfigFuzzyWatchSyncRequest,
)
from asyncnacos.transport.rpc import Rpc
from asyncnacos.utils.backoff import Backoff

from .models import ConfigKey, ConfigKeyEvent, ConfigPattern

__all__ = ["FuzzyWatches"]


class _Dialect:
    """The fuzzy watches of configurations on the wire, whose keys are group keys `dataId+group[+tenant]`."""

    resource = Resource(module="config")
    added = frozenset({"ADD_CONFIG", "CONFIG_CHANGED"})
    removed = "DELETE_CONFIG"

    def request(self, pattern: str, *, watch_type: str, received: list[str] | None, initializing: bool) -> Request[Any]:
        return ConfigFuzzyWatchRequest(
            group_key_pattern=pattern, received_group_keys=received, watch_type=watch_type, initializing=initializing
        )

    def parse(self, raw: str) -> Matched[ConfigKey] | None:
        # Each part escapes `+` and `%`.
        parts = [unquote(part) for part in raw.split("+")]
        if len(parts) not in (2, 3) or not parts[0] or not parts[1]:
            return None
        namespace = parts[2] if len(parts) == 3 else ""
        return Matched(raw=raw, key=ConfigKey(data_id=parts[0], group=parts[1]), namespace=namespace)

    def names(self, key: ConfigKey) -> tuple[str, str]:
        return key.group, key.data_id

    def event(self, kind: ChangeKind, key: ConfigKey) -> ConfigKeyEvent:
        return ConfigKeyEvent(kind=kind, key=key)


class FuzzyWatches(fuzzy.FuzzyWatches[ConfigKey, ConfigKeyEvent]):
    """The fuzzy watches of configurations of a client; see `asyncnacos.core.fuzzy.FuzzyWatches`."""

    def __init__(self, rpc: Rpc, *, namespace: str, backoff: Backoff, timeout: float, resync: float = 180.0) -> None:
        """Prepare to watch; nothing is sent until a watch starts.

        Args:
            rpc: The transport.
            namespace: The namespace of the client.
            backoff: The delays between failed watches.
            timeout: Seconds that the end of the last watch of a pattern waits for the server to cancel it.
            resync: Seconds between renewals of every watched pattern.
        """
        super().__init__(
            rpc,
            _Dialect(),
            namespace=namespace,
            action="watch the fuzzy patterns",
            backoff=backoff,
            timeout=timeout,
            resync=resync,
        )

    def watch(self, watched: ConfigPattern) -> AbstractAsyncContextManager[AsyncIterator[ConfigKeyEvent]]:
        """Follow the keys matching `watched` while the block runs; see `ConfigClient.fuzzy_watch`."""
        return self.watch_pattern(watched.group, watched.data_id)

    def synced(self, request: ConfigFuzzyWatchSyncRequest) -> None:
        """Apply a batch of the keys that match a pattern, or the end of its first batches; never waits."""
        changes = [(context.changed_type, context.group_key) for context in request.contexts or ()]
        self.apply_sync(request.group_key_pattern or "", request.sync_type, changes)

    def changed(self, request: ConfigFuzzyWatchChangeNotifyRequest) -> None:
        """Apply a key that started or stopped matching to every pattern it matches; never waits."""
        self.apply_change(request.group_key, request.change_type)
