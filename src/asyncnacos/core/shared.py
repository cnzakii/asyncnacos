"""SharedEntries, entries that callers share by key and that the server holds from the first join to the last leave."""

import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Hashable, Iterator, Mapping
from contextlib import asynccontextmanager
from functools import partial
from typing import Generic, Protocol, TypeVar

import anyio

from asyncnacos.exceptions import NacosError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff

from .reconcile import Check, Reconciler

__all__ = ["EntryLifecycle", "SharedEntries"]

_logger = logging.getLogger(__name__)

K = TypeVar("K", bound=Hashable)
K_contra = TypeVar("K_contra", bound=Hashable, contravariant=True)
V = TypeVar("V")


class EntryLifecycle(Protocol[K_contra, V]):
    """How the entries of a SharedEntries are made and held on the server."""

    def create(self, key: K_contra) -> V:
        """Return the value of a new entry, before anything is sent, so that pushes for it have a place."""
        ...

    async def open(self, key: K_contra, value: V, settled: Callable[[], Awaitable[None]]) -> None:
        """Give a new entry what its first user needs; an exception fails every user waiting to join.

        Args:
            key: The key of the entry.
            value: Its value.
            settled: Returns once `sync` made a session hold the entry. It raises what the server refused the
                entry with, and UnavailableError when no server answered within the timeout; the entry is
                synced in the background all the same, also when this is never awaited.
        """
        ...

    async def sync(self, session: Session, key: K_contra, value: V | None) -> None:
        """Make `session` hold the entry of `key`, or release it when `value` is None; see Reconciler."""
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

    The mapping is what the client wants the server to hold. It has the value of every key with an entry, including
    one still opening. Only a Reconciler makes the sessions hold it, through `EntryLifecycle.sync`: it replays every
    entry on each new session, syncs it again every `interval` seconds and retries what fails.

    The first `join` of a key creates its entry, which the mapping shows at once, then opens it. Later joins wait
    for that opening and share its outcome: if it fails, all of them fail, and the next join starts afresh. When its
    last user leaves, the entry leaves the mapping. If that user leaves normally, it then waits, within the timeout,
    for the server to release the entry. `end` ends an entry that a session cannot hold, whoever uses it.
    """

    def __init__(
        self,
        lifecycle: EntryLifecycle[K, V],
        *,
        action: str,
        release: str,
        backoff: Backoff,
        timeout: float,
        interval: float | None = None,
        check: Check[K, V] | None = None,
    ) -> None:
        """Create an empty set of entries.

        Args:
            lifecycle: Creates the values and holds them on the server.
            action: What the sync of an entry does, for the log, completing "Could not ...".
            release: What the sync of a key without an entry does, for the log, likewise.
            backoff: The delays between failed syncs.
            timeout: Seconds that an opening waits for the server to hold the entry, and the last normal leave
                for it to release the entry.
            interval: Seconds between two syncs of an entry; None is `RESYNC`. See Reconciler.
            check: Checks the keys that are due together first; see Reconciler.
        """
        self._lifecycle = lifecycle
        self._timeout = timeout
        self._values: dict[K, V] = {}
        self._entries: dict[K, _Entry[V]] = {}
        self._reconciler = Reconciler(
            lifecycle.sync,
            self._values,
            action=action,
            release=release,
            backoff=backoff,
            refresh=True,
            interval=interval,
            check=check,
        )

    @asynccontextmanager
    async def join(self, key: K) -> AsyncGenerator[V]:
        """Hold the entry of `key` while the block runs, opening it if it has no other user.

        Yields:
            The value of the entry, shared with its other users.

        Raises:
            Exception: Whatever `EntryLifecycle.open` raised, for this join and the joins that waited for it.
        """
        entry = await self._enter(key)
        try:
            yield entry.value
        except BaseException:
            self._leave(key, entry)
            raise
        if self._leave(key, entry):
            try:
                await self._reconciler.settled(key, self._timeout)
            except NacosError as exc:
                _logger.warning("Could not release %r on the server; retrying in the background: %s", key, exc.message)

    def mark(self, *keys: K) -> None:
        """Have the reconciler sync `keys`, such as after a push said the server changed them."""
        self._reconciler.mark(*keys)

    def end(self, key: K, value: V, error: Exception) -> None:
        """End the entry of `key`, because a session cannot hold it for `error`; never waits.

        The entry leaves the mapping, the session releases it, and the next join of its key opens a new entry. A
        join still waiting for the opening raises `error`. Users that already hold the entry are not told here: the
        caller tells them, and their leaving then has no effect. Nothing happens if the entry of `key` has another
        value than `value`.
        """
        entry = self._entries.get(key)
        if entry is not None and entry.value is value:
            entry.error = error
            self._drop(key, entry)

    async def serve(self, session: Session) -> None:
        """Replay and sync the entries on `session` until cancelled; see `Reconciler.serve`."""
        await self._reconciler.serve(session)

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
                self._leave(key, entry)
                raise
            if self._entries.get(key) is entry:
                return entry
            if entry.error is not None:
                raise entry.error

    async def _open(self, key: K) -> _Entry[V]:
        entry = _Entry(self._lifecycle.create(key))
        self._entries[key] = entry
        self._values[key] = entry.value
        self._reconciler.mark(key)
        try:
            await self._lifecycle.open(key, entry.value, partial(self._reconciler.settled, key, self._timeout))
            if entry.error is not None:
                # The entry ended before its opening awaited the sync that ended it.
                raise entry.error
        except BaseException as exc:
            if isinstance(exc, Exception):
                entry.error = exc
            # Its own entry alone: one that ended meanwhile may have been followed by another of the key.
            self._drop(key, entry)
            raise
        finally:
            entry.opened.set()
        return entry

    def _leave(self, key: K, entry: _Entry[V]) -> bool:
        """Count one user out of `entry`, and return whether it was the last, which removes the entry."""
        entry.users -= 1
        return not entry.users and self._drop(key, entry)

    def _drop(self, key: K, entry: _Entry[V]) -> bool:
        """Remove `entry`, unless it was removed already, and have the session release it; return whether it did."""
        if self._entries.get(key) is not entry:
            return False
        del self._entries[key]
        del self._values[key]
        self._reconciler.mark(key)
        return True
