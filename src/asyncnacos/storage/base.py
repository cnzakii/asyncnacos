"""Storage, the interface for snapshots and failover data, and StorageKey, which identifies a stored value."""

from typing import Literal, Protocol, runtime_checkable

import msgspec

__all__ = ["Storage", "StorageKey"]


class StorageKey(msgspec.Struct, frozen=True, kw_only=True):
    """Identifies one stored configuration or service.

    Attributes:
        module: The service that the data belongs to.
        namespace: The namespace id. Empty means the public namespace.
        group: The group.
        name: The data id or the service name.
    """

    module: Literal["config", "naming"]
    namespace: str
    group: str
    name: str


@runtime_checkable
class Storage(Protocol):
    """Stores snapshots and reads failover data.

    Snapshots are copies of server data that the client saves. Failover data comes from an operator and overrides
    the server.

    A method may raise ValueError for a key that it cannot store, such as one that is not valid Unicode text.
    """

    async def load_snapshot(self, key: StorageKey) -> bytes | None:
        """Return the last saved snapshot of `key`, or None if there is none or it cannot be read."""
        ...

    async def save_snapshot(self, key: StorageKey, data: bytes) -> None:
        """Replace the snapshot of `key` atomically.

        Args:
            key: The key of the data.
            data: The value as JSON.

        Raises:
            OSError: The write failed and the previous snapshot is still in place. The client logs the failure. It
                saves the next value of the key again, even if the value is the same.
        """
        ...

    async def load_failover(self, key: StorageKey) -> bytes | None:
        """Return the failover data of `key`, or None if there is none or it cannot be read."""
        ...
