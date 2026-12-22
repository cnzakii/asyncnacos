"""Polled, the values that a client follows by reading them again, of what the server pushes nothing of."""

from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Hashable
from contextlib import asynccontextmanager
from typing import Generic, TypeVar

from asyncnacos.exceptions import UnsupportedError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

from .shared import SharedEntries

__all__ = ["Polled"]

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")


class Polled(Generic[K, V]):
    """The followed values of a client that the server pushes nothing of.

    Each followed key is read every `interval` seconds, and on each new session; see Reconciler, which also
    retries the reads that fail. Subscriptions of one key share those reads, which the first of them starts and
    the last ends; the server holds nothing for them, so ending sends nothing. Each value that differs from the
    one held is published to the subscriptions, None for a key that does not exist. A read that raises
    UnsupportedError, which no retry can help, ends the subscriptions of its key with that error; a subscription
    that starts afterwards starts afresh.
    """

    def __init__(
        self,
        read: Callable[[K, Session], Awaitable[V | None]],
        *,
        action: str,
        backoff: Backoff,
        timeout: float,
        interval: float = 10.0,
    ) -> None:
        """Prepare to follow; nothing is read until a subscription starts.

        Args:
            read: Reads the value of a key on a session, None when the key does not exist.
            action: What reading does, for the log, completing "Could not ...".
            backoff: The delays between failed reads in the background.
            timeout: Seconds that the first subscription of a key waits for its first read.
            interval: Seconds between two reads of a key, by default those of the official client; see
                alibaba/nacos@3.3.1:api/src/main/java/com/alibaba/nacos/api/ai/constant/AiConstants.java:167
        """
        self._read = read
        # The EntryLifecycle of the followed keys is the object itself, which ends the entries no session can read.
        self._shared: SharedEntries[K, Latest[V | None]] = SharedEntries(
            self, action=action, release="stop following", backoff=backoff, timeout=timeout, interval=interval
        )

    def create(self, key: K) -> Latest[V | None]:
        """Return the value of a newly followed key; see `EntryLifecycle.create`."""
        return Latest(None)

    async def open(self, key: K, value: Latest[V | None], settled: Callable[[], Awaitable[None]]) -> None:
        """Wait for the first read of the key; see `EntryLifecycle.open`."""
        await settled()

    async def sync(self, session: Session, key: K, value: Latest[V | None] | None) -> None:
        """Read a followed key on `session` and publish its value if it changed; see `EntryLifecycle.sync`.

        Raises:
            NacosError: Whatever `read` raised; an UnsupportedError also ended the subscriptions of the key.
        """
        if value is None:
            # The server holds nothing for a reader, so there is nothing to release.
            return
        try:
            current = await self._read(key, session)
        except UnsupportedError as exc:
            # Retrying cannot help: its readers get the reason.
            value.close(exc)
            self._shared.end(key, value, exc)
            raise
        if current != value.value:
            value.publish(current)

    @asynccontextmanager
    async def subscribe(self, key: K) -> AsyncGenerator[AsyncIterator[V | None]]:
        """Follow `key` while the block runs: the iterator yields its value, then each one that differs."""
        async with self._shared.join(key) as latest:
            yield aiter(latest)

    async def serve(self, session: Session) -> None:
        """Read the followed keys on `session` until cancelled."""
        await self._shared.serve(session)

    def close(self) -> None:
        """End the iteration of every subscription, as the client closes."""
        for latest in self._shared.values():
            latest.close()
