"""SharedEntries, entries that callers share by key and that the server holds from the first join to the last leave."""

import logging
from collections.abc import AsyncGenerator, Hashable, Iterator, Mapping
from contextlib import asynccontextmanager
from typing import Generic, NoReturn, Protocol, TypeVar

import anyio

from asyncnacos.exceptions import NacosError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff

from .reconcile import Check, Reconciler

__all__ = ["EntryFailed", "EntryLifecycle", "SharedEntries"]

_logger = logging.getLogger(__name__)

K = TypeVar("K", bound=Hashable)
K_contra = TypeVar("K_contra", bound=Hashable, contravariant=True)
V = TypeVar("V")


class EntryFailed(Exception):
    """Raised by `EntryLifecycle.sync` for an entry that a session cannot hold, after telling its users why."""


class EntryLifecycle(Protocol[K_contra, V]):
    """How the entries of a SharedEntries are made and held on the server."""

    def create(self, key: K_contra) -> V:
        """Return the value of a new entry, before anything is sent, so that pushes for it have a place."""
        ...

    async def open(self, key: K_contra, value: V) -> None:
        """Make the server hold the entry for its first user; an exception fails every user waiting to join."""
        ...

    async def close(self, key: K_contra, value: V) -> None:
        """Make the server release the entry after its last user left normally."""
        ...

    async def sync(self, session: Session, key: K_contra, value: V | None) -> None:
        """Make `session` hold the entry of `key`, or release it when `value` is None; see Reconciler.

        Raises:
            EntryFailed: The session cannot hold the entry, whose users were told so; the entry then ends.
        """
        ...


class _Entry(Generic[V]):
    """One shared entry: its value, how many users hold it, and the outcome of its opening."""

    def __init__(self, value: V) -> None:
        self.value = value
        self.users = 1
        self.opened = anyio.Event()
        self.error: Exception | None = None


class SharedEntries(Mapping[K, V]):
    """Reference-counted entries, each held on the server for as long as a user holds it, on every session.

    The first `join` of a key creates its entry, which the mapping shows at once, then opens it on the server;
    later joins wait for that opening and share its outcome, so a failed opening fails all of them and the next
    join starts afresh. The last user that leaves normally closes the entry on the server within the timeout; a
    user that leaves by an exception or a cancellation leaves the release to the reconciler, which also takes
    over a close that failed or timed out. The reconciler replays every entry on each new session and resyncs
    them periodically through `EntryLifecycle.sync`. An entry that a sync fails with EntryFailed ends: it leaves
    the mapping, the session releases it, the next join of its key opens a new entry, and its users leave it
    without effect. Opening, closing and syncing a key exclude one another.

    The mapping holds the value of every key that has an entry, including one still opening.
    """

    def __init__(
        self,
        lifecycle: EntryLifecycle[K, V],
        *,
        action: str,
        backoff: Backoff,
        resync: float | None,
        timeout: float,
        check: Check[K, V] | None = None,
    ) -> None:
        """Create an empty set of entries.

        Args:
            lifecycle: Creates the values and holds them on the server.
            action: What a sync does, for the log, completing "Could not ...".
            backoff: The delays between failed syncs.
            resync: Seconds between syncs of every entry, or None for none.
            timeout: Seconds that the last normal leave waits for the close.
            check: Checks each batch of keys to sync at once first; see Reconciler.
        """
        self._lifecycle = lifecycle
        self._timeout = timeout
        self._values: dict[K, V] = {}
        self._entries: dict[K, _Entry[V]] = {}
        self._reconciler = Reconciler(
            self._sync, self._values, action=action, backoff=backoff, resync=resync, check=check
        )

    @asynccontextmanager
    async def join(self, key: K) -> AsyncGenerator[V]:
        """Hold the entry of `key` while the block runs, opening it on the server if it has no other user.

        Yields:
            The value of the entry, shared with its other users.

        Raises:
            Exception: Whatever `EntryLifecycle.open` raised, for this join and the joins that waited for it.
        """
        entry = await self._enter(key)
        try:
            yield entry.value
        except BaseException:
            if self._leave(key, entry):
                self._reconciler.mark(key)
            raise
        if self._leave(key, entry):
            await self._close(key, entry.value)

    def mark(self, *keys: K) -> None:
        """Have the reconciler sync `keys`, such as after a push said the server changed them."""
        self._reconciler.mark(*keys)

    async def serve(self, session: Session) -> NoReturn:
        """Replay and sync the entries on `session` until cancelled; see `Reconciler.serve`."""
        return await self._reconciler.serve(session)

    def __getitem__(self, key: K) -> V:
        return self._values[key]

    def __iter__(self) -> Iterator[K]:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    async def _enter(self, key: K) -> _Entry[V]:
        while True:
            entry = self._entries.get(key)
            if entry is None:
                return await self._open(key)
            entry.users += 1
            try:
                await entry.opened.wait()
            except BaseException:
                if self._leave(key, entry):
                    self._reconciler.mark(key)
                raise
            if self._entries.get(key) is entry:
                return entry
            if entry.error is not None:
                raise entry.error

    async def _open(self, key: K) -> _Entry[V]:
        entry = _Entry(self._lifecycle.create(key))
        self._entries[key] = entry
        self._values[key] = entry.value
        opened = False
        try:
            async with self._reconciler.locked(key):
                await self._lifecycle.open(key, entry.value)
            opened = True
        except Exception as exc:
            entry.error = exc
            raise
        finally:
            entry.opened.set()
            if not opened:
                self._remove(key)
                self._reconciler.mark(key)
        return entry

    async def _sync(self, session: Session, key: K, value: V | None) -> None:
        try:
            await self._lifecycle.sync(session, key, value)
        except EntryFailed:
            # A user that left meanwhile released the entry, or has the reconciler release it.
            if self._values.get(key) is value:
                self._remove(key)
                await self._lifecycle.sync(session, key, None)

    def _leave(self, key: K, entry: _Entry[V]) -> bool:
        """Count one user out of `entry`, and return whether it was the last, which removes the entry."""
        entry.users -= 1
        if entry.users or self._entries.get(key) is not entry:
            return False
        self._remove(key)
        return True

    def _remove(self, key: K) -> None:
        del self._entries[key]
        del self._values[key]

    async def _close(self, key: K, value: V) -> None:
        closed = False
        try:
            with anyio.move_on_after(self._timeout):
                async with self._reconciler.locked(key):
                    await self._lifecycle.close(key, value)
                closed = True
        except NacosError as exc:
            _logger.warning("Could not release %r on the server; retrying in the background: %s", key, exc.message)
        finally:
            if not closed:
                self._reconciler.mark(key)
