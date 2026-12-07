"""Reconciler, the one implementation of keeping what the server holds equal to what the client wants."""

import math
import weakref
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Hashable, Iterable, Iterator, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Generic, NoReturn, TypeVar

import anyio

from asyncnacos.exceptions import UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.failure import report_failure, report_recovery

__all__ = ["Check", "KeySync", "Reconciler"]

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")

KeySync = Callable[[Session, K, V | None], Awaitable[None]]
"""Makes the server hold, on one session, the value of a key, or nothing for a key that maps to None."""

Check = Callable[[Session, Mapping[K, V | None]], Awaitable[Iterable[K]]]
"""Checks a batch of keys with requests that cover several keys, and returns those that still need a sync."""


class Reconciler(Generic[K, V]):
    """Makes each session of a connection hold what the client wants for a set of keys.

    The client keeps what it wants in `wanted`, a mapping from each key to its value, and marks a key whenever
    what the server holds for it may differ: after a change of the wanted value, after an owner gave up removing
    it, or after a push says the server changed it. While a session is served, the marked keys are synced one
    by one, each with its wanted value, or with None when it is no longer wanted. At the start of each session
    every wanted key is synced, because a new connection holds nothing; every `resync` seconds, all of them are
    synced again.

    A failure is kept to its key: the other keys are synced all the same, each failure is reported by the shared
    policy with its key, and the failed key is synced again after a backoff of its own, so `serve` never fails
    and a key marked meanwhile never waits for the retry of another. UnavailableError says that no server
    answers, which the other keys would meet too, so it ends the round and leaves every key not yet synced to
    one retry. A failure of `check` covers its whole batch, which is retried together.

    Every change of what the server holds for a key, by `sync`, by `check` or by an owner, happens while holding
    the lock of that key, `locked(key)`, so that changes reach the server in the order they were made. A sync
    holds the lock of its own key alone; a check holds those of its batch.
    """

    def __init__(
        self,
        sync: KeySync[K, V],
        wanted: Mapping[K, V],
        *,
        action: str,
        backoff: Backoff,
        resync: float | None = None,
        check: Check[K, V] | None = None,
    ) -> None:
        """Prepare to serve; nothing runs until `serve` is called.

        Args:
            sync: Makes the server hold the value of one key on a session; it raises to have the key retried.
            wanted: What the client wants, read as each key is synced; the client keeps changing it.
            action: What a sync does, for the log, completing "Could not ...".
            backoff: The delays between the retries of a failed key.
            resync: Seconds between syncs of every wanted key, or None to sync only marked keys.
            check: Runs first for each round of marked keys, which it narrows down to those it returns; None
                syncs every marked key.
        """
        self._sync = sync
        self._wanted = wanted
        self._action = action
        self._backoff = backoff
        self._resync = resync
        self._check = check
        self._marked: set[K] = set()
        self._wake = anyio.Event()
        self._locks: weakref.WeakValueDictionary[K, anyio.Lock] = weakref.WeakValueDictionary()

    def mark(self, *keys: K) -> None:
        """Sync `keys` on the session being served, or on the next one; marking never waits."""
        self._marked.update(keys)
        self._wake.set()

    @asynccontextmanager
    async def locked(self, key: K) -> AsyncGenerator[None]:
        """Hold the lock of `key`, which every change of what the server holds for it holds."""
        lock = self._locks.get(key)
        if lock is None:
            lock = self._locks[key] = anyio.Lock()
        async with lock:
            yield

    async def serve(self, session: Session) -> NoReturn:
        """Sync every wanted key on `session`, then each marked key and the periodic resyncs, until cancelled.

        Run it once per session, as `each_session` does. Marks left from an earlier session are dropped, since
        what that connection held went with it.
        """
        self._marked = set(self._wanted)
        # When each failed key is synced again, and the delays of its later retries; the keys that one failure
        # left share both.
        retries: dict[K, tuple[float, Iterator[float]]] = {}
        resync_at = self._next_resync()
        while True:
            if not self._marked:
                wake_at = min([resync_at, *(retry_at for retry_at, _ in retries.values())])
                with anyio.move_on_after(wake_at - anyio.current_time()):
                    await self._wake.wait()
            self._wake = anyio.Event()
            now = anyio.current_time()
            if now >= resync_at:
                self._marked.update(self._wanted)
                resync_at = self._next_resync()
            self._marked.update(key for key, (retry_at, _) in retries.items() if retry_at <= now)
            batch, self._marked = self._marked, set()
            failures = await self._round(session, batch)
            failed: dict[K, tuple[float, Iterator[float]]] = {}
            for keys, action, exc in failures:
                _, delays = retries.get(keys[0], (0.0, self._backoff.delays()))
                delay = next(delays)
                report_failure(exc, action, delay)
                failed.update(dict.fromkeys(keys, (anyio.current_time() + delay, delays)))
            for key in batch:
                retries.pop(key, None)
            retries.update(failed)
            if not retries:
                report_recovery()

    def _next_resync(self) -> float:
        return anyio.current_time() + (math.inf if self._resync is None else self._resync)

    async def _round(self, session: Session, keys: Collection[K]) -> list[tuple[list[K], str, Exception]]:
        """Sync `keys`, and return the failures, each with the keys it leaves to one retry and what failed."""
        try:
            pending = list(await self._checked(session, keys))
        except Exception as exc:
            return [(list(keys), self._action, exc)]
        failures: list[tuple[list[K], str, Exception]] = []
        for index, key in enumerate(pending):
            try:
                async with self.locked(key):
                    await self._sync(session, key, self._wanted.get(key))
            except UnavailableError as exc:
                failures.append((pending[index:], self._action, exc))
                break
            except Exception as exc:
                failures.append(([key], f"{self._action} for {key!r}", exc))
        return failures

    async def _checked(self, session: Session, keys: Collection[K]) -> Iterable[K]:
        if self._check is None or not keys:
            return keys

        async with AsyncExitStack() as stack:
            for key in keys:
                await stack.enter_async_context(self.locked(key))
            return await self._check(session, {key: self._wanted.get(key) for key in keys})
