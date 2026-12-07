"""Reconciler, the one implementation of keeping what the server holds equal to what the client wants."""

import math
import weakref
from collections.abc import AsyncGenerator, Awaitable, Callable, Hashable, Iterable, Iterator, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Generic, NoReturn, TypeVar

import anyio

from asyncnacos.exceptions import UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.failure import report_failure, report_recovery

__all__ = ["RESYNC", "Check", "KeySync", "Reconciler"]

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")

RESYNC = 180.0
"""Seconds after which a reconciler syncs a key again, the interval at which the official client sends all of its
listens and fuzzy watches again; see
alibaba/nacos@3.3.1:client/src/main/java/com/alibaba/nacos/client/config/impl/ClientWorker.java:828
"""

KeySync = Callable[[Session, K, V | None], Awaitable[None]]
"""Makes the server hold, on one session, the value of a key, or nothing for a key that maps to None."""

Check = Callable[[Session, Mapping[K, V | None]], Awaitable[Iterable[K]]]
"""Checks a batch of keys with requests that cover several keys, and returns those that still need a sync."""


class _Key(Generic[V]):
    """What a reconciler plans for one key.

    Attributes:
        due: When the key is synced next, on the AnyIO clock; infinite while nothing is planned.
        doubt: Until when a request for the key that failed or was cut may still reach the server.
        delays: The delays of its next retries while its syncs fail, else None.
        last: The last wanted value that a sync or a change of the key started with.
    """

    __slots__ = ("delays", "doubt", "due", "last")

    def __init__(self, due: float) -> None:
        self.due = due
        self.doubt = -math.inf
        self.delays: Iterator[float] | None = None
        self.last: V | None = None


class Reconciler(Generic[K, V]):
    """Makes each session of a connection hold what the client wants for a set of keys, key by key.

    The client keeps what it wants in `wanted`, a mapping from each key to its value. A caller that needs the
    outcome of a change makes it itself inside `changing(key)`; every other difference is left to `serve` with
    `mark(key)`, such as a wanted value that changed without a request, or a push saying that the server changed
    the key. While a session is served, each key is synced with its wanted value, or with None once it is no
    longer wanted, at a time of its own:

    - at the start of the session, because a new connection holds nothing, and at once when it is marked;
    - after a backoff of its own when its sync failed;
    - `RESYNC` seconds after a request for it failed or was cut, in `serve` or in `changing`, by an error, a
      timeout or a cancellation: such a request may still reach the server, even after the requests that
      followed it, and this sync undoes what it did;
    - with `refresh`, `RESYNC` seconds after each sync, for as long as it is wanted.

    A key that is no longer wanted is forgotten once it was released with none of these left.

    A failure is kept to its key: it is reported by the shared policy with the key and changes the time of no
    other key, so `serve` never fails. UnavailableError says that no server answers, which is no fault of the
    key: it is reported without the key, and the next sync waits for a backoff that grows until a server
    answers. A failure of `check` covers its whole batch, which is retried together. Syncs run one at a time,
    so a sync holds the next ones back for as long as the server takes to answer it, at most the timeout of the
    request.

    Every change of what the server holds for a key, by `sync`, by `check` or inside `changing`, happens while
    holding the lock of that key, so that changes reach the server in the order they were made. A sync holds the
    lock of its own key alone; a check holds those of its batch.
    """

    def __init__(
        self,
        sync: KeySync[K, V],
        wanted: Mapping[K, V],
        *,
        action: str,
        backoff: Backoff,
        refresh: bool,
        check: Check[K, V] | None = None,
    ) -> None:
        """Prepare to serve; nothing runs until `serve` is called.

        Args:
            sync: Makes the server hold the value of one key on a session; it raises to have the key retried.
            wanted: What the client wants, read as each key is synced; the client keeps changing it.
            action: What a sync does, for the log, completing "Could not ...".
            backoff: The delays between the retries of a failed key.
            refresh: Whether a wanted key is synced again every `RESYNC` seconds, which finds what the server
                changed without a push. False is for a sync that the server announces to other clients each
                time, such as a registration, which it pushes to every subscriber of the service.
            check: Runs first for the keys that are due together, which it narrows down to those it returns;
                None syncs every key that is due.
        """
        self._sync = sync
        self._wanted = wanted
        self._action = action
        self._backoff = backoff
        self._refresh = refresh
        self._check = check
        # Every key that is wanted, awaits a sync or may still be held by the session.
        self._keys: dict[K, _Key[V]] = {}
        self._failing: set[K] = set()
        self._wake = anyio.Event()
        self._locks: weakref.WeakValueDictionary[K, anyio.Lock] = weakref.WeakValueDictionary()

    def mark(self, *keys: K) -> None:
        """Sync `keys` at once on the session being served, or on the next one; marking never waits."""
        for key in keys:
            self._state(key, -math.inf).due = -math.inf
        self._wake.set()

    def last(self, key: K) -> V | None:
        """Return the last wanted value that a sync or a change of `key` started with, or None if none is known.

        A release that has to name what it releases reads it here; the value is kept until the key is forgotten.
        """
        state = self._keys.get(key)
        return None if state is None else state.last

    @asynccontextmanager
    async def changing(self, key: K) -> AsyncGenerator[None]:
        """Hold the lock of `key` while the block makes the server hold what is wanted for it now.

        A block that ends normally counts as a sync. One that raises, is cancelled or never got the lock leaves
        the key to `serve`, which syncs it at once and again `RESYNC` seconds later.
        """
        try:
            async with self._lock(key):
                released = self._started(key, self._state(key, math.inf)) is None
                yield
                self._synced(key, released)
                # The loop of `serve` may be waiting for an earlier time than the one this planned.
                self._wake.set()
        except BaseException:
            self._state(key, -math.inf).doubt = anyio.current_time() + RESYNC
            self.mark(key)
            raise

    async def serve(self, session: Session) -> NoReturn:
        """Sync every wanted key on `session`, then each key when it is due, until cancelled.

        Run it once per session, as `each_session` does. A key that an earlier session left to be released is
        released on this one too, since a request that was cut may have been sent on it.
        """
        for key in self._wanted:
            self._state(key, -math.inf)
        for state in self._keys.values():
            state.due, state.delays = -math.inf, None
        self._failing.clear()
        outage: Iterator[float] | None = None
        while True:
            now = anyio.current_time()
            due = [key for key, state in self._keys.items() if state.due <= now]
            if not due:
                self._wake = anyio.Event()
                with anyio.move_on_after(min((state.due for state in self._keys.values()), default=math.inf) - now):
                    await self._wake.wait()
                continue
            for key in await self._checked(session, due):
                if await self._sync_key(session, key):
                    outage = None
                else:
                    outage = outage or self._backoff.delays()
                    await anyio.sleep(next(outage))

    def _state(self, key: K, due: float) -> _Key[V]:
        state = self._keys.get(key)
        if state is None:
            state = self._keys[key] = _Key(due)
        return state

    def _lock(self, key: K) -> anyio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = self._locks[key] = anyio.Lock()
        return lock

    async def _checked(self, session: Session, keys: Sequence[K]) -> Iterable[K]:
        """Return those of `keys` that need a sync: all of them without a check, else those the check returns."""
        if self._check is None:
            return keys

        async with AsyncExitStack() as stack:
            for key in keys:
                await stack.enter_async_context(self._lock(key))
            values = {key: self._starting(key, self._keys[key]) for key in keys}
            try:
                pending = set(await self._check(session, values))
            except Exception as exc:
                self._failed(list(values), exc, self._action)
                return ()
            for key, value in values.items():
                if key not in pending:
                    self._succeeded(key, value is None)
            return [key for key in values if key in pending]

    async def _sync_key(self, session: Session, key: K) -> bool:
        """Sync `key`, unless its owner released it meanwhile, and return whether a server answered."""
        async with self._lock(key):
            state = self._keys.get(key)
            if state is None:
                return True
            value = self._starting(key, state)
            try:
                await self._sync(session, key, value)
            except UnavailableError as exc:
                self._failed([key], exc, self._action)
                return False
            except Exception as exc:
                self._failed([key], exc, f"{self._action} for {key!r}")
            else:
                self._succeeded(key, value is None)
        return True

    def _started(self, key: K, state: _Key[V]) -> V | None:
        """Return the wanted value of `key`, which a sync or a change that holds its lock starts with."""
        value = self._wanted.get(key)
        if value is not None:
            state.last = value
        return value

    def _starting(self, key: K, state: _Key[V]) -> V | None:
        # A mark that comes during the sync makes the key due again.
        state.due = math.inf
        return self._started(key, state)

    def _succeeded(self, key: K, released: bool) -> None:
        self._keys[key].delays = None
        self._failing.discard(key)
        self._synced(key, released)
        if not self._failing:
            report_recovery()

    def _synced(self, key: K, released: bool) -> None:
        """Plan the next sync of `key`, whose lock is held, after a sync or a change that released it or not."""
        state = self._keys[key]
        now = anyio.current_time()
        if state.due <= now:
            return

        if now < state.doubt:
            state.due = min(state.due, state.doubt)
        elif released and key not in self._wanted:
            del self._keys[key]
        elif self._refresh:
            state.due = min(state.due, now + RESYNC)

    def _failed(self, keys: Sequence[K], error: Exception, action: str) -> None:
        """Plan one retry of `keys`, whose locks are held, after a sync or a check of them raised `error`."""
        now = anyio.current_time()
        delays = self._keys[keys[0]].delays or self._backoff.delays()
        delay = next(delays)
        for key in keys:
            state = self._keys[key]
            state.delays = delays
            state.doubt = now + RESYNC
            state.due = min(state.due, now + delay)
        self._failing.update(keys)
        report_failure(error, action, delay)
