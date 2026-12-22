"""Reconciler, the one engine that makes the server hold what the client declares, with the one failure policy."""

import logging
import math
from collections.abc import Awaitable, Callable, Hashable, Iterable, Iterator, Mapping, Sequence
from typing import Generic, TypeVar

import anyio
from anyio.abc import TaskGroup

from asyncnacos.exceptions import UnansweredError, UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.failure import log_failure, log_recovery

__all__ = ["RESYNC", "Check", "KeySync", "Reconciler"]

_logger = logging.getLogger(__name__)

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")

RESYNC = 180.0
"""Seconds for which a request that failed may still reach the server, after which its key is synced again; also the
interval at which the official client sends all of its listens and fuzzy watches again; see
alibaba/nacos@3.3.1:client/src/main/java/com/alibaba/nacos/client/config/impl/ClientWorker.java:828
"""

# The most requests that one reconciler keeps on their way, so that a new session is not sent every key at once.
_IN_FLIGHT = 32

KeySync = Callable[[Session, K, V | None], Awaitable[None]]
"""Makes the server hold, on the given session alone, the value of a key, or nothing for a key that maps to None."""

Check = Callable[[Session, Mapping[K, V]], Awaitable[Iterable[K]]]
"""Compares wanted keys with the server in requests that cover several keys, and returns those that need a sync.

It may make the session hold again what it holds already, as one request both listens to configurations and
compares them, but it releases nothing.
"""


class _Waiter:
    """A caller that awaits the answer to a sync of a key; unless patient, it gets a refusal as `error`."""

    __slots__ = ("done", "error", "patient")

    def __init__(self, patient: bool) -> None:
        self.done = anyio.Event()
        self.error: Exception | None = None
        self.patient = patient


class _Key(Generic[V]):
    """What a reconciler plans for one key.

    Attributes:
        due: When the key is synced next, on the AnyIO clock; infinite while nothing is planned.
        doubt: Until when a request for the key that failed may still reach the server.
        patience: Until when the key is retried with its backoff while the server refuses it.
        until: When the server keeps nothing of a released key anyway.
        busy: Whether a request for the key is on its way.
        delays: The delays of its next retries while its syncs fail, else None.
        failing: What the last sync of the key failed to do, as it was logged, if the server refused it.
        refusal: What the server refused the key with, if that was the last failure of its syncs.
        last: The last wanted value that a sync of the key started with.
        asked: The callers that await the answer to the request on its way.
        waiters: The callers that await the answer to the next one.
    """

    __slots__ = (
        "asked",
        "busy",
        "delays",
        "doubt",
        "due",
        "failing",
        "last",
        "patience",
        "refusal",
        "until",
        "waiters",
    )

    def __init__(self) -> None:
        self.due = -math.inf
        self.doubt = -math.inf
        self.patience = math.inf
        self.until = math.inf
        self.busy = False
        self.delays: Iterator[float] | None = None
        self.failing: str | None = None
        self.refusal: Exception | None = None
        self.last: V | None = None
        self.asked: list[_Waiter] = []
        self.waiters: list[_Waiter] = []


class Reconciler(Generic[K, V]):
    """Makes each session of a connection hold what the client wants for a set of keys, key by key.

    The client declares what it wants in `wanted`, a mapping from each key to its value, and calls `mark(key)`
    whenever a key may differ from the server: its wanted value changed, or a push says that the server changed
    it. The reconciler alone sends the requests, through `sync`, with the wanted value of the key at that time,
    or None once it is no longer wanted. Each key has one request on its way at most, so its changes reach the
    server in the order they were made, and a key never waits for another, beyond the few dozen requests that a
    reconciler keeps on their way at once. A caller that needs the outcome of its change marks the key, then
    awaits `settled(key)`.

    While a session is served, a key is synced:

    - at the start of the session, because a new connection holds nothing, and at once when it is marked;
    - with `refresh`, `interval` seconds after each sync, for as long as it is wanted;
    - after a failure, as the outcome of the request says, which is the one failure policy of the client:

      - UnavailableError, raised as itself or as UnansweredError, says that no server answered, which is no fault
        of the key: the key is retried with a backoff of its own for as long as it takes, and the failure is
        logged without the key, and its recovery once every key it failed for was answered or forgotten. After
        UnansweredError the request may still reach the server, even after those that followed it, so the key is
        synced once more `RESYNC` seconds later.
      - Any other exception says that the server refused the key, which may be an error that passes: the key
        is retried with its backoff for `RESYNC` seconds at most, and synced once more at their end if a retry
        succeeded. After them it is given up with one warning: a released key is forgotten, and a wanted one
        is tried again only every `RESYNC` seconds.

    A key that is no longer wanted is forgotten once it was released with no sync left to make, when the time
    given to `mark` as `until` has passed, and when the session ends, since the server drops what a closed
    connection held. `serve` never fails.
    """

    def __init__(
        self,
        sync: KeySync[K, V],
        wanted: Mapping[K, V],
        *,
        action: str,
        release: str,
        backoff: Backoff,
        refresh: bool,
        interval: float | None = None,
        check: Check[K, V] | None = None,
    ) -> None:
        """Prepare to serve; nothing runs until `serve` is called.

        Args:
            sync: Makes the server hold the value of one key on a session, which it sends its requests on alone;
                what it raises decides the retry, see the class.
            wanted: What the client wants, read as each key is synced; the client keeps changing it.
            action: What the sync of a wanted key does, for the log, completing "Could not ...".
            release: What the sync of a key that is no longer wanted does, for the log, likewise.
            backoff: The delays between the retries of a failed key.
            refresh: Whether a wanted key is synced again every `interval` seconds, which finds what the server
                changed without a push. False is for a sync that the server announces to other clients each
                time, such as a registration, which it pushes to every subscriber of the service.
            interval: Seconds between two syncs of a wanted key with `refresh`; None is `RESYNC`. A shorter one is
                for what the server never pushes, which the syncs alone read. The failure policy keeps `RESYNC`.
            check: Runs first for the wanted keys that are due together, which it narrows down to those it
                returns; None syncs every key that is due. A check that the server refuses is run again on each
                half of its keys, down to the key that the server refuses, which alone fails.
        """
        self._sync = sync
        self._wanted = wanted
        self._action = action
        self._release = release
        self._backoff = backoff
        self._refresh = refresh
        self._interval = interval
        self._check = check
        # Every key that is wanted, awaits a sync or may still be held by the session.
        self._keys: dict[K, _Key[V]] = {}
        # The actions logged as failing for want of an answer, each with the keys still unanswered; the first sync
        # that succeeds once none is left logs its recovery.
        self._down: dict[str, set[K]] = {}
        self._wake = anyio.Event()
        self._limit = anyio.Semaphore(_IN_FLIGHT)
        self._serving = False

    def mark(self, *keys: K, until: float = math.inf) -> None:
        """Sync `keys` at once on the session being served, or on the next one; marking never waits.

        Args:
            keys: The keys that may differ from the server.
            until: For keys that are not wanted: when the server keeps nothing of them anyway, on the AnyIO
                clock, as when what they held expires. They are then forgotten, synced or not.
        """
        for key in keys:
            if key in self._wanted or self._serving:
                state = self._state(key)
                state.due, state.until = -math.inf, until
            elif key in self._keys:
                # Without a session, the server holds nothing of a key that is not wanted.
                self._forget(key)
        self._wake.set()

    async def settled(self, key: K, timeout: float | None = None, *, patient: bool = False) -> None:
        """Return once the server answered a sync of `key` that started after its last mark.

        A caller that changed what is wanted of a key marks it, then awaits the outcome of its change here. A key
        that awaits no sync is settled at once, as is one that the reconciler forgets meanwhile, of which the
        server holds nothing.

        Args:
            key: The key.
            timeout: The most seconds to wait, or None to wait for as long as it takes.
            patient: Whether to wait through the refusals of the server, for the retries of the reconciler,
                until one succeeds or the reconciler forgets the key. Nothing is raised then without `timeout`.

        Raises:
            UnavailableError: No server answered within `timeout`: as UnansweredError when a request for the key
                may still reach a server, else as itself. The reconciler goes on trying.
            Exception: Whatever the server refused the sync with, which the reconciler retries by its policy.
        """
        state = self._keys.get(key)
        if state is None:
            return

        waiter = _Waiter(patient)
        if state.due <= anyio.current_time():
            state.waiters.append(waiter)
        elif state.busy:
            state.asked.append(waiter)
        elif state.delays is not None:
            state.waiters.append(waiter)
        else:
            return
        with anyio.move_on_after(timeout):
            await waiter.done.wait()
            if waiter.error is not None:
                raise waiter.error
            return
        state = self._keys.get(key)
        sent = state is not None and (state.busy or anyio.current_time() < state.doubt)
        failure = UnansweredError if sent else UnavailableError
        raise failure(f"No server answered within {timeout} s: could not {self._verb(key)} for {key!r}")

    def last(self, key: K) -> V | None:
        """Return the last wanted value that a sync of `key` started with, or None if none is known.

        A release that has to name what it releases reads it here; the value is kept until the key is forgotten.
        """
        state = self._keys.get(key)
        return None if state is None else state.last

    async def serve(self, session: Session) -> None:
        """Sync every wanted key on `session`, then each key when it is due, until cancelled.

        Run it once per session, as `each_session` does.
        """
        for key in self._wanted:
            self._state(key)
        self._serving = True
        try:
            async with anyio.create_task_group() as tasks:
                while True:
                    due = self._due()
                    if not due:
                        self._wake = anyio.Event()
                        idle = (state for state in self._keys.values() if not state.busy)
                        with anyio.move_on_at(min((min(state.due, state.until) for state in idle), default=math.inf)):
                            await self._wake.wait()
                        continue
                    self._send(tasks, session, due)
        finally:
            self._serving = False
            self._reset()

    def _state(self, key: K) -> _Key[V]:
        state = self._keys.get(key)
        if state is None:
            state = self._keys[key] = _Key()
        return state

    def _verb(self, key: K) -> str:
        return self._action if key in self._wanted else self._release

    def _due(self) -> list[K]:
        """Return the keys to sync now, after forgetting those that the server keeps nothing of anyway."""
        now = anyio.current_time()
        due: list[K] = []
        for key, state in list(self._keys.items()):
            if state.busy:
                continue
            if state.until <= now and key not in self._wanted:
                if state.refusal is not None:
                    # Its retry came too late, as on a busy machine: it is given up as _refused would have.
                    self._give_up(state.refusal, f"{self._release} for {key!r}")
                elif state.delays is not None:
                    _logger.warning("Gave up trying to %s for %r, which the server keeps no longer", self._release, key)
                self._forget(key)
            elif state.due <= now:
                due.append(key)
        return due

    def _send(self, tasks: TaskGroup, session: Session, due: Sequence[K]) -> None:
        """Start one request for each of `due`, with what is wanted of it now."""
        batch: dict[K, V] = {}
        for key in due:
            state = self._keys[key]
            # A mark that comes during the request makes the key due again.
            state.busy, state.due = True, math.inf
            state.asked, state.waiters = state.waiters, []
            value = self._wanted.get(key)
            if value is not None:
                state.last, state.until = value, math.inf
            if value is None or self._check is None:
                tasks.start_soon(self._sync_key, session, key, value)
            else:
                batch[key] = value
        if self._check is not None and batch:
            tasks.start_soon(self._check_keys, tasks, session, self._check, batch)

    async def _check_keys(self, tasks: TaskGroup, session: Session, check: Check[K, V], values: Mapping[K, V]) -> None:
        keys = list(values)
        try:
            async with self._limit:
                pending = set(await check(session, values))
        except UnavailableError as exc:
            self._unanswered(keys, exc, self._action)
        except Exception as exc:
            if len(keys) == 1:
                self._refused(keys[0], exc, self._action)
                return
            # A key that the server refuses must not hold back the others of its batch.
            for half in (keys[: len(keys) // 2], keys[len(keys) // 2 :]):
                tasks.start_soon(self._check_keys, tasks, session, check, {key: values[key] for key in half})
        else:
            for key, value in values.items():
                if key not in pending:
                    self._done(key, released=False)
                elif self._wanted.get(key) is value:
                    tasks.start_soon(self._sync_key, session, key, value)
                else:
                    # Its owner released or replaced it meanwhile: it is synced as it is wanted now instead.
                    self._unsent(key).due = -math.inf

    async def _sync_key(self, session: Session, key: K, value: V | None) -> None:
        action = self._release if value is None else self._action
        try:
            async with self._limit:
                await self._sync(session, key, value)
        except UnavailableError as exc:
            self._unanswered([key], exc, action)
        except Exception as exc:
            self._refused(key, exc, action)
        else:
            self._done(key, released=value is None)

    def _answered(self, key: K, error: Exception | None) -> _Key[V]:
        """End the request of `key` that the server answered, with `error` or well, and tell who awaited it."""
        state = self._keys[key]
        state.busy = False
        for keys in self._down.values():
            keys.discard(key)
        for waiter in state.asked:
            if error is not None and waiter.patient:
                state.waiters.append(waiter)
            else:
                waiter.error = error
                waiter.done.set()
        state.asked = []
        self._wake.set()
        return state

    def _done(self, key: K, *, released: bool) -> None:
        """Plan the next sync of `key` after one that succeeded."""
        state = self._answered(key, None)
        state.delays, state.patience, state.refusal = None, math.inf, None
        # An action has recovered once every key that it failed for was answered, or forgotten.
        recovered = sorted(action for action, keys in self._down.items() if not keys)
        for action in recovered:
            del self._down[action]
        # The release of a key that could not be held is no recovery.
        if state.failing == f"{self._release if released else self._action} for {key!r}":
            recovered.append(state.failing)
        state.failing = None
        if recovered:
            log_recovery(recovered)
        now = anyio.current_time()
        if state.due <= now:
            return

        refresh = now + (RESYNC if self._interval is None else self._interval) if self._refresh else math.inf
        if now < state.doubt:
            # A refresh that comes sooner than the doubt ends is not put off by it.
            state.due = state.doubt if released else min(state.doubt, refresh)
        elif released and key not in self._wanted:
            self._forget(key)
        else:
            state.due = refresh

    def _refused(self, key: K, error: Exception, action: str) -> None:
        """Plan the retry of `key` after the server refused it, or give it up once it was retried for long enough."""
        state = self._keys[key]
        action = f"{action} for {key!r}"
        # A refusal that reaches a caller is the caller's to report.
        told = not all(waiter.patient for waiter in state.asked) or state.failing == action
        self._answered(key, error)
        now = anyio.current_time()
        if state.patience == math.inf:
            state.patience = now + RESYNC
            # What the server refused it may have done all the same, as when a write times out on its side.
            state.doubt = max(state.doubt, state.patience)
        state.delays = state.delays or self._backoff.delays()
        delay = next(state.delays)
        state.failing, state.refusal = action, error
        if now + delay < min(state.patience, state.until):
            log_failure(error, action, delay, repeated=told)
            state.due = min(state.due, now + delay)
            return

        if key in self._wanted or state.due <= now:
            log_failure(error, f"{action}, which the server keeps refusing", RESYNC, repeated=False)
            state.due = min(state.due, now + RESYNC)
        else:
            self._give_up(error, action)
            self._forget(key)

    @staticmethod
    def _give_up(error: Exception, action: str) -> None:
        log_failure(error, f"{action}, which the server keeps refusing; giving up", None, repeated=False)

    def _unanswered(self, keys: Sequence[K], error: UnavailableError, action: str) -> None:
        """Plan one retry of `keys`, whose request no server answered, so that they stay together."""
        now = anyio.current_time()
        delays = self._keys[keys[0]].delays or self._backoff.delays()
        delay = next(delays)
        for key in keys:
            state = self._unsent(key)
            state.delays, state.refusal = delays, None
            if isinstance(error, UnansweredError):
                state.doubt = now + RESYNC
            state.due = min(state.due, now + delay)
        log_failure(error, action, delay, repeated=action in self._down)
        self._down.setdefault(action, set()).update(keys)

    def _unsent(self, key: K) -> _Key[V]:
        """End the request of `key` without an answer: who awaited it awaits the next, ahead of who came since."""
        state = self._keys[key]
        state.busy = False
        state.waiters[:0] = state.asked
        state.asked = []
        self._wake.set()
        return state

    def _forget(self, key: K) -> None:
        """Forget `key`, of which the server holds nothing, which settles it for who awaits it."""
        for keys in self._down.values():
            keys.discard(key)
        for waiter in self._keys.pop(key).waiters:
            waiter.done.set()

    def _reset(self) -> None:
        """Forget what the session that ended held: the next one holds nothing, so every wanted key is due on it."""
        for key, state in list(self._keys.items()):
            fresh: _Key[V] = _Key()
            fresh.waiters = state.asked + state.waiters
            fresh.failing = state.failing
            self._keys[key] = fresh
            if key not in self._wanted:
                self._forget(key)
