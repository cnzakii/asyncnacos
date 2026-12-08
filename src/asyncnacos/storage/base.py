"""Storage, the contract of local snapshots and failover data, and StorageKey, what they are stored under."""

from typing import Literal, Protocol, runtime_checkable

import msgspec

__all__ = ["Storage", "StorageKey"]


class StorageKey(msgspec.Struct, frozen=True, kw_only=True):
    """The identity of one stored configuration or service.

    Attributes:
        module: Which service the data belongs to.
        namespace: The namespace, empty for the public one.
        group: The group.
        name: The data id or the service name.
    """

    module: Literal["config", "naming"]
    namespace: str
    group: str
    name: str


@runtime_checkable
class Storage(Protocol):
    """Snapshots the client keeps of server data, and failover data an operator provides to override it.

    A method may raise ValueError for a key that it cannot store, such as one that is not valid Unicode text.
    """

    async def load_snapshot(self, key: StorageKey) -> bytes | None:
        """Return the last saved snapshot of `key`, or None when there is none or it cannot be read."""
        ...

    async def save_snapshot(self, key: StorageKey, data: bytes) -> None:
        """Replace the snapshot of `key` with `data`, the JSON of a value, atomically.

        Raises:
            OSError: The write failed, which leaves the previous snapshot. The client logs the failure and saves
                the next value of the key again, even an equal one.
        """
        ...

    async def load_failover(self, key: StorageKey) -> bytes | None:
        """Return the failover data of `key`, or None when it has none or it cannot be read."""
        ...
