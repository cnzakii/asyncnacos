"""LocalData, the reads of server data that fall back on failover and snapshot data, and the snapshot writer."""

import logging
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from types import TracebackType
from typing import Any, Generic, Self, TypeVar

import msgspec

from asyncnacos.exceptions import AuthError, NacosError
from asyncnacos.storage.base import Storage, StorageKey
from asyncnacos.utils.background import background
from asyncnacos.utils.failure import report_failure, report_recovery
from asyncnacos.utils.latest import Latest

__all__ = ["LocalData"]

_logger = logging.getLogger(__name__)

V = TypeVar("V")


class LocalData(Generic[V]):
    """The local copies of one service's data: failover data that overrides the server, and snapshots of it.

    A read takes the failover data of a key if there is any, else asks the server, else, when the server fails for
    any reason but a refused permission, takes the last snapshot. What the server sent is only remembered by the
    caller; a writer task of this object saves the latest remembered value of each key, so that a caller, such as
    a push handler, never waits for the disk, and skips a value equal to the one last saved for its key, which it
    keeps in memory. A save that fails is reported by the shared policy, as an error with its traceback, and the
    next value remembered for its key is saved even when it is equal. The writer runs while the object is entered
    with `async with`; leaving normally saves what is still pending, while an exception or a cancellation drops
    it. Without a storage, there is no failover data, no snapshot is kept and a read fails when the server does.
    """

    def __init__(
        self, storage: Storage | None, *, type: Any, failover: Callable[[StorageKey, bytes], V | None]
    ) -> None:
        """Prepare the local copies; nothing is read or written until the object is entered.

        Args:
            storage: Where the copies are kept, or None to keep none.
            type: The type of a value, such as `ConfigItem | None`, which snapshots hold as JSON.
            failover: Builds a value from the failover data of a key, or returns None when the data holds none.
        """
        self._storage = storage
        self._type = type
        self._failover = failover
        self._pending: dict[StorageKey, V] = {}
        # The value saved, or about to be, of each key.
        self._saved: dict[StorageKey, V] = {}
        self._remembered: Latest[None] = Latest(None)
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        await self._stack.enter_async_context(
            background(_write, self._storage, self._pending, self._saved, self._remembered)
        )
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self._stack.__aexit__(exc_type, exc, traceback)
        if exc_type is None:
            await _save(self._storage, self._pending, self._saved)

    async def read(self, key: StorageKey, load: Callable[[], Awaitable[V]]) -> V:
        """Return the failover value of `key` if it has one, else what `load` returns as `LocalData.fetch` does.

        Raises:
            AuthError: The server refused the permission.
            NacosError: The server failed otherwise and `key` has no usable snapshot; the error of `load`.
        """
        value = await self.failover(key)
        if value is not None:
            return value
        return await self.fetch(key, load)

    async def fetch(self, key: StorageKey, load: Callable[[], Awaitable[V]]) -> V:
        """Return what `load` returns from the server and remember it for the snapshot, or the snapshot when it fails.

        The snapshot is used when `load` raises any NacosError but AuthError, which is raised as is, since a refused
        permission must not be hidden behind old data.

        Raises:
            AuthError: The server refused the permission.
            NacosError: The server failed otherwise and `key` has no usable snapshot; the error of `load`.
        """
        try:
            value = await load()
        except AuthError:
            raise
        except NacosError as exc:
            return await self._snapshot(key, exc)
        self.remember(key, value)
        return value

    async def failover(self, key: StorageKey) -> V | None:
        """Return the value of the failover data of `key`, or None when it has none or none usable; read anew."""
        if self._storage is None:
            return None

        data = await self._storage.load_failover(key)
        if data is None:
            return None
        _logger.debug("Using the failover data of %s", key)
        return self._failover(key, data)

    def remember(self, key: StorageKey, value: V) -> None:
        """Have the writer save `value` as the snapshot of `key` unless it was saved already; never waits."""
        if self._storage is None or (key in self._saved and self._saved[key] == value):
            return

        self._saved[key] = value
        self._pending[key] = value
        self._remembered.publish(None)

    async def _snapshot(self, key: StorageKey, error: NacosError) -> V:
        data = None if self._storage is None else await self._storage.load_snapshot(key)
        if data is None:
            raise error
        try:
            value = msgspec.json.decode(data, type=self._type)
        except msgspec.DecodeError as exc:
            _logger.warning("The snapshot of %s does not hold a valid value; ignoring it: %s", key, exc)
            raise error from None
        _logger.warning("Using the snapshot of %s: %s", key, error.message)
        return value


async def _write(
    storage: Storage | None, pending: dict[StorageKey, V], saved: dict[StorageKey, V], remembered: Latest[None]
) -> None:
    async for _ in remembered:
        await _save(storage, pending, saved)


async def _save(storage: Storage | None, pending: dict[StorageKey, V], saved: dict[StorageKey, V]) -> None:
    if storage is None:
        return

    while pending:
        key = next(iter(pending))
        value = pending[key]
        try:
            await storage.save_snapshot(key, msgspec.json.encode(value))
        except Exception as exc:
            report_failure(exc, f"save the snapshot of {key}")
            # The next value of the key, even an equal one, is saved again.
            if saved.get(key) is value:
                del saved[key]
        else:
            report_recovery()
        if pending.get(key) is value:
            del pending[key]
