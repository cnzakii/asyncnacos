"""MemoryStorage: a Storage in memory whose failover data a test writes and whose saves it can hold."""

import anyio

from asyncnacos.storage.base import StorageKey

__all__ = ["MemoryStorage"]


class MemoryStorage:
    """A Storage that keeps everything in dictionaries.

    Attributes:
        snapshots: The current snapshot of each key.
        failover: The failover data of each key, which a test writes.
        saved: Every snapshot saved, in order.
        hold: While not set, a save waits for it after recording itself in `saved`; set by default.
    """

    def __init__(self) -> None:
        self.snapshots: dict[StorageKey, bytes] = {}
        self.failover: dict[StorageKey, bytes] = {}
        self.saved: list[tuple[StorageKey, bytes]] = []
        self.hold = anyio.Event()
        self.hold.set()

    async def load_snapshot(self, key: StorageKey) -> bytes | None:
        """Return the snapshot of `key`, or None."""
        return self.snapshots.get(key)

    async def save_snapshot(self, key: StorageKey, data: bytes) -> None:
        """Record the save, wait for `hold`, then keep `data` as the snapshot of `key`."""
        self.saved.append((key, data))
        await self.hold.wait()
        self.snapshots[key] = data

    async def load_failover(self, key: StorageKey) -> bytes | None:
        """Return the failover data of `key`, or None."""
        return self.failover.get(key)
