"""ServerSource, the interface for a source of the server list."""

from collections.abc import AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Protocol, runtime_checkable

from ..address import Address

__all__ = ["ServerSource"]


@runtime_checkable
class ServerSource(Protocol):
    """Provides the list of servers that a client may connect to."""

    def watch(self) -> AbstractAsyncContextManager[AsyncIterator[Sequence[Address]]]:
        """Follow the server list while the context is open.

        The iterator yields the current list, which is not empty, then each changed list. After the first list, a
        failure is logged and the last list stays in use.

        Raises:
            UnavailableError: On entering, the first list could not be obtained.
        """
        ...
