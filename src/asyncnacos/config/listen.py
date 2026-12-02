"""Watches, the configurations that watches follow, kept current by listening to them on the server."""

import hashlib
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import aclosing, asynccontextmanager
from functools import partial
from typing import NoReturn

from asyncnacos.core.failover import Followed, close_all, follow_failover
from asyncnacos.core.local import LocalData
from asyncnacos.core.shared import SharedEntries
from asyncnacos.exceptions import ServerError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages.config import (
    ConfigBatchListenRequest,
    ConfigChangeBatchListenResponse,
    ConfigListenContext,
    ConfigQueryRequest,
)
from asyncnacos.storage.base import StorageKey
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.backoff import Backoff

from .filters import ConfigFilter
from .models import ConfigItem, ConfigKey

__all__ = ["Watches", "failover_item", "local_key", "query", "read"]

_logger = logging.getLogger(__name__)

_NOT_FOUND = 300
_BATCH = 3000
_LISTEN = Resource(module="config")

_Watched = Followed[ConfigItem | None]
"""One watched configuration, whose value the server and the failover data give, after the filters."""


def local_key(namespace: str, key: ConfigKey) -> StorageKey:
    """Return the key that the local copies of a configuration are kept under."""
    return StorageKey(module="config", namespace=namespace, group=key.group, name=key.data_id)


def failover_item(key: StorageKey, data: bytes) -> ConfigItem:
    """Return the configuration that failover data holds: its content as is, decoded as UTF-8."""
    content = data.decode(errors="replace")
    return ConfigItem(data_id=key.name, group=key.group, content=content, md5=_md5(content))


def read(item: ConfigItem | None, filters: Sequence[ConfigFilter]) -> ConfigItem | None:
    """Return `item` as the caller reads it: after each filter, in reverse order."""
    if item is None:
        return None

    for each in reversed(filters):
        item = each.on_read(item)
    return item


async def query(rpc: Rpc, namespace: str, key: ConfigKey, *, notify: bool) -> ConfigItem | None:
    """Read a configuration from the server, unfiltered; None when it does not exist.

    Args:
        rpc: The transport.
        namespace: The namespace of the client.
        key: The configuration.
        notify: Whether a push of the server caused the read, which the server is told.

    Raises:
        UnavailableError: No server answered.
        AuthError: The server refused the permission.
        ServerError: The server answered with another failure.
    """
    request = ConfigQueryRequest(data_id=key.data_id, group=key.group, tenant=namespace)
    resource = Resource(module="config", namespace=namespace, group=key.group, name=key.data_id)
    try:
        response = await rpc.request(request, resource=resource, headers={"notify": "true" if notify else "false"})
    except ServerError as exc:
        if exc.code == _NOT_FOUND:
            return None
        raise
    content = response.content or ""
    return ConfigItem(
        data_id=key.data_id,
        group=key.group,
        content=content,
        md5=response.md5 or _md5(content),
        type=response.content_type or None,
        encrypted_data_key=response.encrypted_data_key or None,
        last_modified=response.last_modified or None,
    )


class _Listening:
    """The EntryLifecycle of the watched configurations: read on the first watch, listened to on every session."""

    def __init__(
        self, rpc: Rpc, local: LocalData[ConfigItem | None], *, namespace: str, filters: Sequence[ConfigFilter]
    ) -> None:
        self._rpc = rpc
        self._local = local
        self._namespace = namespace
        self._filters = filters

    def create(self, key: ConfigKey) -> _Watched:
        return Followed(None, partial(read, filters=self._filters))

    async def open(self, key: ConfigKey, value: _Watched) -> None:
        stored = local_key(self._namespace, key)
        value.failover = await self._local.failover(stored)
        if value.failover is None:
            value.take(await self._local.fetch(stored, partial(query, self._rpc, self._namespace, key, notify=False)))
        value.publish()

    async def close(self, key: ConfigKey, value: _Watched) -> None:
        await self._listen(False, [(key, "")])

    async def check(self, session: Session, values: Mapping[ConfigKey, _Watched | None]) -> list[ConfigKey]:
        """Stop listening to the keys no longer watched, listen to the others, and return those to refresh.

        Those are the keys that the server says changed and those whose server value the client does not know,
        such as one that a watch started on failover data.
        """
        released = [(key, "") for key, watched in values.items() if watched is None]
        watched = {key: value for key, value in values.items() if value is not None}
        for batch in _batches(released):
            await self._listen(False, batch)
        refresh = {key: None for key, value in watched.items() if not value.known}
        for batch in _batches([(key, _held_md5(value)) for key, value in watched.items()]):
            response = await self._listen(True, batch)
            for changed in response.changed_configs:
                key = ConfigKey(data_id=changed.data_id or "", group=changed.group or "")
                if key in watched:
                    refresh[key] = None
        return list(refresh)

    async def sync(self, session: Session, key: ConfigKey, value: _Watched | None) -> None:
        """Read a watched configuration that `check` returned again, or stop listening to it once unwatched."""
        if value is None:
            await self._listen(False, [(key, "")])
            return

        item = await query(self._rpc, self._namespace, key, notify=True)
        self._local.remember(local_key(self._namespace, key), item)
        _logger.debug("The configuration %s of group %s changed", key.data_id, key.group)
        value.take(item)

    async def _listen(self, listen: bool, keys: Sequence[tuple[ConfigKey, str]]) -> ConfigChangeBatchListenResponse:
        contexts = [
            ConfigListenContext(group=key.group, md5=md5, data_id=key.data_id, tenant=self._namespace)
            for key, md5 in keys
        ]
        request = ConfigBatchListenRequest(listen=listen, config_listen_contexts=contexts)
        return await self._rpc.request(request, resource=_LISTEN)


class Watches:
    """The watched configurations of a client.

    Watches of one key share one entry, which is read when the first watch starts, as `ConfigClient.get` reads,
    and listened to on the server by batches of at most 3000 keys. A change push, the start of a watch and each
    new session have the key checked; every `resync` seconds, all of them are. Each key that the server says
    changed is read again on its own, so that one that cannot be read keeps no other from its watches. The
    failover data of every watched key is read again every `failover_interval` seconds, whether a server is
    connected or not, and wins over the server while it exists; once it is deleted, the watches go back to the
    server value, or keep the failover value until the server has sent one.
    """

    def __init__(
        self,
        rpc: Rpc,
        local: LocalData[ConfigItem | None],
        *,
        namespace: str,
        filters: Sequence[ConfigFilter],
        backoff: Backoff,
        timeout: float,
        resync: float = 180.0,
        failover_interval: float = 5.0,
    ) -> None:
        """Prepare to watch; nothing is sent until a watch starts.

        Args:
            rpc: The transport.
            local: The failover and snapshot data of the configurations.
            namespace: The namespace of the client.
            filters: Applied in reverse order to what watches read.
            backoff: The delays between failed listens.
            timeout: Seconds that the end of the last watch of a key waits for the server to stop listening.
            resync: Seconds between listens to every watched key.
            failover_interval: Seconds between reads of the failover data of the watched keys.
        """
        self._local = local
        self._namespace = namespace
        self._failover_interval = failover_interval
        listening = _Listening(rpc, local, namespace=namespace, filters=filters)
        self._shared = SharedEntries(
            listening,
            action="listen to the watched configurations",
            backoff=backoff,
            resync=resync,
            timeout=timeout,
            check=listening.check,
        )

    @asynccontextmanager
    async def watch(self, key: ConfigKey) -> AsyncGenerator[AsyncIterator[ConfigItem | None]]:
        """Follow `key` while the block runs; see `ConfigClient.watch`."""
        async with self._shared.join(key) as watched, aclosing(aiter(watched.values)) as values:
            self._shared.mark(key)
            yield values

    def changed(self, key: ConfigKey) -> None:
        """Have the server asked about `key`, which a push says changed; never waits."""
        if key in self._shared:
            self._shared.mark(key)

    async def serve(self, session: Session) -> NoReturn:
        """Listen to the watched keys on `session` until cancelled."""
        return await self._shared.serve(session)

    async def follow_failover(self) -> NoReturn:
        """Read the failover data of the watched keys every `failover_interval` seconds until cancelled."""
        await follow_failover(
            self._local,
            self._shared,
            partial(local_key, self._namespace),
            interval=self._failover_interval,
            action="read the failover data of the watched configurations",
        )

    def close(self) -> None:
        """End the iteration of every watch, as the client closes."""
        close_all(self._shared.values())


def _batches(keys: Sequence[tuple[ConfigKey, str]]) -> list[Sequence[tuple[ConfigKey, str]]]:
    return [keys[start : start + _BATCH] for start in range(0, len(keys), _BATCH)]


def _held_md5(watched: _Watched) -> str:
    item = watched.server
    return "" if item is None else item.md5


def _md5(content: str) -> str:
    return hashlib.md5(content.encode(), usedforsecurity=False).hexdigest()
