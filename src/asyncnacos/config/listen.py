"""Watches, the configurations that watches follow, kept current by listening to them on the server."""

import hashlib
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import aclosing, asynccontextmanager
from functools import partial
from typing import NoReturn

from asyncnacos.core.failover import Followed, close_all, follow_failover, server_value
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


async def query(
    rpc: Rpc, namespace: str, key: ConfigKey, *, notify: bool, session: Session | None = None
) -> ConfigItem | None:
    """Read a configuration from the server, unfiltered; None when it does not exist.

    Args:
        rpc: The transport.
        namespace: The namespace of the client.
        key: The configuration.
        notify: Whether a push of the server caused the read, which the server is told.
        session: The session to read on alone, or None for any; see `Rpc.request`.

    Raises:
        UnavailableError: No server answered.
        AuthError: The server refused the permission.
        ServerError: The server answered with another failure.
    """
    request = ConfigQueryRequest(data_id=key.data_id, group=key.group, tenant=namespace)
    resource = Resource(module="config", namespace=namespace, group=key.group, name=key.data_id)
    try:
        headers = {"notify": "true" if notify else "false"}
        response = await rpc.request(request, resource=resource, headers=headers, session=session)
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


class Watches:
    """The watched configurations of a client.

    Watches of one key share one entry, which every session reads and listens to; see Reconciler. A key is read
    on its own, then listened to with the MD5 that was read, so that one that cannot be read or listened to keeps
    no other from its watches; the first watch of a key waits for both. A change push and each new session have
    the key compared with the server, as has every `RESYNC` seconds: the keys that are due together are listened
    to by batches of at most 3000, each with the MD5 that the client holds, and those that the server says changed
    are read again. A batch that the server refuses is split down to the key it refuses. The failover data of
    every watched key is read again every `failover_interval` seconds, whether a server is connected or not, and
    wins over the server while it exists; once it is deleted, the watches go back to the server value, or keep
    the failover value until the server has sent one.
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
        failover_interval: float = 5.0,
    ) -> None:
        """Prepare to watch; nothing is sent until a watch starts.

        Args:
            rpc: The transport.
            local: The failover and snapshot data of the configurations.
            namespace: The namespace of the client.
            filters: Applied in reverse order to what watches read.
            backoff: The delays between failed listens.
            timeout: Seconds that the first watch of a key waits for its first read and its listen, and the end
                of the last one for the server to stop listening.
            failover_interval: Seconds between reads of the failover data of the watched keys.
        """
        self._rpc = rpc
        self._local = local
        self._namespace = namespace
        self._filters = filters
        self._failover_interval = failover_interval
        # The EntryLifecycle of the watched configurations is the object itself.
        self._shared: SharedEntries[ConfigKey, _Watched] = SharedEntries(
            self,
            action="listen to the watched configurations",
            release="stop listening to the configurations",
            backoff=backoff,
            timeout=timeout,
            check=self._compare,
        )

    def create(self, key: ConfigKey) -> _Watched:
        """Return what the watches of a key read; see `EntryLifecycle.create`."""
        return Followed(None, partial(read, filters=self._filters))

    async def open(self, key: ConfigKey, value: _Watched, settled: Callable[[], Awaitable[None]]) -> None:
        """Give the first watch of a key its failover value, else the server value or the snapshot."""
        stored = local_key(self._namespace, key)
        value.failover = await self._local.failover(stored)
        if value.failover is None:
            value.take(await self._local.fetch(stored, partial(server_value, value, settled)))
        value.publish()

    async def sync(self, session: Session, key: ConfigKey, value: _Watched | None) -> None:
        """Read a watched configuration and listen to it with what was read, or stop listening once unwatched.

        The official client listens again likewise after it read a change, which tells the server the MD5 it
        holds; see alibaba/nacos@3.3.1:client/src/main/java/com/alibaba/nacos/client/config/impl/ClientWorker.java:1119
        """
        if value is None:
            await self._listen(session, False, [(key, "")])
            return

        # The first read of a watch is no answer to a change, as in the official client; see
        # alibaba/nacos@3.3.1:client/src/main/java/com/alibaba/nacos/client/config/impl/ClientWorker.java:1201
        item = await query(self._rpc, self._namespace, key, notify=value.known, session=session)
        self._local.remember(local_key(self._namespace, key), item)
        _logger.debug("The configuration %s of group %s changed", key.data_id, key.group)
        value.take(item)
        if (await self._listen(session, True, [(key, _held_md5(value))])).changed_configs:
            # It changed again between the read and the listen, which no push tells.
            self._shared.mark(key)

    async def _compare(self, session: Session, values: Mapping[ConfigKey, _Watched]) -> list[ConfigKey]:
        """Listen to the watched keys with the MD5 held of each, and return those to read: the `Check` of the keys.

        Those are the keys that the server says changed, and those whose server value the client does not know,
        such as one that a watch started on failover data, which have no MD5 to listen with yet.
        """
        refresh = {key: None for key, value in values.items() if not value.known}
        for batch in _batches([(key, _held_md5(value)) for key, value in values.items() if value.known]):
            response = await self._listen(session, True, batch)
            for changed in response.changed_configs:
                key = ConfigKey(data_id=changed.data_id or "", group=changed.group or "")
                if key in values:
                    refresh[key] = None
        return list(refresh)

    async def _listen(
        self, session: Session, listen: bool, keys: Sequence[tuple[ConfigKey, str]]
    ) -> ConfigChangeBatchListenResponse:
        contexts = [
            ConfigListenContext(group=key.group, md5=md5, data_id=key.data_id, tenant=self._namespace)
            for key, md5 in keys
        ]
        request = ConfigBatchListenRequest(listen=listen, config_listen_contexts=contexts)
        return await self._rpc.request(request, resource=_LISTEN, session=session)

    @asynccontextmanager
    async def watch(self, key: ConfigKey) -> AsyncGenerator[AsyncIterator[ConfigItem | None]]:
        """Follow `key` while the block runs; see `ConfigClient.watch`."""
        async with self._shared.join(key) as watched, aclosing(aiter(watched.values)) as values:
            yield values

    def changed(self, key: ConfigKey) -> None:
        """Have the server asked about `key`, which a push says changed; never waits."""
        if key in self._shared:
            self._shared.mark(key)

    async def serve(self, session: Session) -> None:
        """Listen to the watched keys on `session` until cancelled."""
        await self._shared.serve(session)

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
