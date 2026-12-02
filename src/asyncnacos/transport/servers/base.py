"""ServerSource, the contract of a server list source."""

from collections.abc import AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Protocol, runtime_checkable

from ..address import Address

__all__ = ["ServerSource"]


@runtime_checkable
class ServerSource(Protocol):
    """Where a client learns the servers it may connect to."""

    def watch(self) -> AbstractAsyncContextManager[AsyncIterator[Sequence[Address]]]:
        """Follow the server list while the context is open.

        The iterator yields the current non-empty list first, then each changed list. Entering the context
        raises UnavailableError when the first list cannot be obtained; later failures keep the last list and
        are logged.
        """
        ...
