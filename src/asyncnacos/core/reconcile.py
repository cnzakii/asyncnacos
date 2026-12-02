"""Reconciler, the one implementation of keeping what the server holds equal to what the client wants."""

import math
import weakref
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Hashable, Iterable, Mapping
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
    policy with its key, and only the failed keys are synced again after the backoff, so `serve` never fails.
    UnavailableError says that no server answers, which the other keys would meet too, so it ends the round and
    leaves every key not yet synced to the retry. A failure of `check` covers its whole batch.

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
            backoff: The delays between rounds that failed.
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
        delays = self._backoff.delays()
        resync_at = self._next_resync()
        while True:
            if not self._marked:
                with anyio.move_on_after(resync_at - anyio.current_time()):
                    await self._wake.wait()
            self._wake = anyio.Event()
            if anyio.current_time() >= resync_at:
                self._marked.update(self._wanted)
                resync_at = self._next_resync()
            batch, self._marked = self._marked, set()
            failed, failures = await self._round(session, batch)
            if not failed:
                report_recovery()
                delays = self._backoff.delays()
                continue
            self._marked.update(failed)
            delay = next(delays)
            for action, exc in failures:
                report_failure(exc, action, delay)
            await anyio.sleep(delay)

    def _next_resync(self) -> float:
        return anyio.current_time() + (math.inf if self._resync is None else self._resync)

    async def _round(self, session: Session, keys: Collection[K]) -> tuple[set[K], list[tuple[str, Exception]]]:
        """Sync `keys`, and return those to retry with the failures to report, each with what failed."""
        try:
            pending = list(await self._checked(session, keys))
        except Exception as exc:
            return set(keys), [(self._action, exc)]
        failed: set[K] = set()
        failures: list[tuple[str, Exception]] = []
        for index, key in enumerate(pending):
            try:
                async with self.locked(key):
                    await self._sync(session, key, self._wanted.get(key))
            except UnavailableError as exc:
                failed.update(pending[index:])
                failures.append((self._action, exc))
                break
            except Exception as exc:
                failed.add(key)
                failures.append((f"{self._action} for {key!r}", exc))
        return failed, failures

    async def _checked(self, session: Session, keys: Collection[K]) -> Iterable[K]:
        if self._check is None or not keys:
            return keys

        async with AsyncExitStack() as stack:
            for key in keys:
                await stack.enter_async_context(self.locked(key))
            return await self._check(session, {key: self._wanted.get(key) for key in keys})
