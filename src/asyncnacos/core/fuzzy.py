"""FuzzyWatches, the one implementation of the fuzzy watches of the services, with their patterns and matches."""

import logging
from collections.abc import AsyncGenerator, AsyncIterator, Hashable, Iterable
from contextlib import aclosing, asynccontextmanager
from typing import Any, Generic, Literal, NoReturn, Protocol, TypeVar

import msgspec

from asyncnacos.exceptions import NacosError, ServerError, UnsupportedError
from asyncnacos.protocol import PUBLIC_NAMESPACE, Request, Resource
from asyncnacos.protocol.abilities import FUZZY_WATCH
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

from .shared import EntryFailed, SharedEntries

__all__ = ["ChangeKind", "Dialect", "FuzzyWatches", "Matched", "Matches", "pattern_matches", "server_pattern"]

_logger = logging.getLogger(__name__)

_SPLITTER = ">>"
_ANY = "*"
_WATCH = "WATCH"
_CANCEL_WATCH = "CANCEL_WATCH"
_INIT_FINISHED = "FINISH_FUZZY_WATCH_INIT_NOTIFY"
_OVER_LIMIT = frozenset({50310, 50311})
_UNSUPPORTED = "The server does not support fuzzy watches, which need Nacos 3.0 or later"

ChangeKind = Literal["added", "removed"]
"""Whether a key started or stopped matching a pattern."""


class _Ordered(Hashable, Protocol):
    def __lt__(self, other: Any, /) -> bool: ...


K = TypeVar("K", bound=_Ordered)
E = TypeVar("E")
E_co = TypeVar("E_co", covariant=True)


def server_pattern(namespace: str, group: str, name: str) -> str:
    """Return the pattern the server watches for a namespace, a group pattern and a name pattern.

    The empty namespace is spelled `public`, as the server spells it.
    """
    return _SPLITTER.join((namespace or PUBLIC_NAMESPACE, group, name))


def pattern_matches(watched: str, *, namespace: str, group: str, name: str) -> bool:
    """Return whether a resource matches a pattern of `server_pattern`, as the server decides.

    Each part of the pattern is exact, `*`, `prefix*`, `*suffix` or `*infix*`.
    """
    parts = watched.split(_SPLITTER)
    return (
        parts[0] == (namespace or PUBLIC_NAMESPACE) and _part_matches(parts[1], group) and _part_matches(parts[2], name)
    )


def _part_matches(part: str, value: str) -> bool:
    core = part.strip(_ANY)
    if _ANY not in part:
        return part == value
    if part.startswith(_ANY) and part.endswith(_ANY):
        return core in value
    if part.startswith(_ANY):
        return value.endswith(core)
    return part.endswith(_ANY) and value.startswith(core)


class Matches(Generic[K]):
    """The keys that match one watched pattern, as the server reports them, and the events of each reader.

    Every update publishes the new set once, however many keys it changes. Each reader of `events` compares the
    sets it reads, so a reader that falls behind gets at most one event per key and none for a key that came
    and went meanwhile. `fail` ends every reading with an error and `close` ends it quietly.

    Attributes:
        initialized: Whether the server finished sending the keys that matched when the watch started.
    """

    def __init__(self) -> None:
        self.initialized = False
        self._keys: Latest[frozenset[K]] = Latest(frozenset())
        self._error: NacosError | None = None

    @property
    def keys(self) -> frozenset[K]:
        """The keys that match now."""
        return self._keys.value

    def update(self, *, added: Iterable[K] = (), removed: Iterable[K] = ()) -> None:
        """Add and remove keys in one change."""
        self._keys.publish(self._keys.value.union(added).difference(removed))

    def fail(self, error: NacosError) -> None:
        """End every reading, present and future, with `error` once it has read the current keys."""
        self._error = error
        self._keys.close()

    def close(self) -> None:
        """End every reading, present and future, once it has read the current keys."""
        self._keys.close()

    async def events(self) -> AsyncGenerator[tuple[ChangeKind, K]]:
        """Yield an `added` event for each key that matches, then an event for each later change, sorted by key.

        Raises:
            NacosError: The error given to `fail`, after the events of the keys read before it.
        """
        known: frozenset[K] = frozenset()
        async for keys in self._keys:
            for key in sorted(keys - known):
                yield "added", key
            for key in sorted(known - keys):
                yield "removed", key
            known = keys
        if self._error is not None:
            raise self._error


class Matched(msgspec.Struct, Generic[K], frozen=True, kw_only=True, order=True):
    """A key that matches a pattern, with its spelling on the wire.

    Attributes:
        raw: The key as the server spells it, which watching the pattern again sends back.
        key: The key.
        namespace: The namespace of the key.
    """

    raw: str
    key: K
    namespace: str


class Dialect(Protocol[K, E_co]):
    """How the fuzzy watches of one service are spelled on the wire and given to readers.

    Attributes:
        resource: What the watch requests act on, for the signer.
        added: The kinds of change that mean a key matches.
        removed: The kind of change that means a key stopped matching.
    """

    resource: Resource
    added: frozenset[str]
    removed: str

    def request(self, pattern: str, *, watch_type: str, received: list[str] | None, initializing: bool) -> Request[Any]:
        """Return the request that starts or cancels watching `pattern`."""
        ...

    def parse(self, raw: str) -> Matched[K] | None:
        """Return the key that the server spells `raw`, or None when it spells none."""
        ...

    def names(self, key: K) -> tuple[str, str]:
        """Return the group and the name of `key`, which a pattern matches."""
        ...

    def event(self, kind: ChangeKind, key: K) -> E_co:
        """Return what a reader gets when `key` starts or stops matching."""
        ...


class _Patterns(Generic[K, E]):
    """The EntryLifecycle of the watched patterns: watched on the server from the first watch to the last."""

    def __init__(self, rpc: Rpc, dialect: Dialect[K, E]) -> None:
        self._rpc = rpc
        self._dialect = dialect

    def create(self, key: str) -> Matches[Matched[K]]:
        return Matches()

    async def open(self, key: str, value: Matches[Matched[K]]) -> None:
        if not await self._supported():
            raise UnsupportedError(_UNSUPPORTED)
        await self._watch(key, value)

    async def close(self, key: str, value: Matches[Matched[K]]) -> None:
        if await self._supported():
            await self._cancel(key)

    async def sync(self, session: Session, key: str, value: Matches[Matched[K]] | None) -> None:
        """Watch the pattern again on `session`, or cancel it when released.

        Raises:
            EntryFailed: The session cannot keep the watch, whose readers were given the reason.
        """
        supported = session.abilities.get(FUZZY_WATCH, False)
        if value is None:
            if supported:
                await self._cancel(key)
        elif supported:
            await self._rewatch(key, value)
        else:
            value.fail(UnsupportedError(_UNSUPPORTED))
            raise EntryFailed

    async def _supported(self) -> bool:
        return (await self._rpc.abilities()).get(FUZZY_WATCH, False)

    async def _rewatch(self, key: str, matches: Matches[Matched[K]]) -> None:
        try:
            await self._watch(key, matches)
        except ServerError as exc:
            if exc.code not in _OVER_LIMIT:
                raise
            _logger.warning("The server refused the fuzzy watch of %s again: %s", key, exc.message)
            matches.fail(exc)
            raise EntryFailed from exc

    async def _watch(self, key: str, matches: Matches[Matched[K]]) -> None:
        received = sorted(matched.raw for matched in matches.keys)
        request = self._dialect.request(key, watch_type=_WATCH, received=received, initializing=not matches.initialized)
        await self._rpc.request(request, resource=self._dialect.resource)

    async def _cancel(self, key: str) -> None:
        request = self._dialect.request(key, watch_type=_CANCEL_WATCH, received=None, initializing=False)
        await self._rpc.request(request, resource=self._dialect.resource)


class FuzzyWatches(Generic[K, E]):
    """The fuzzy watches of one service of a client.

    Watches of one pattern share one watch on the server, which the first of them starts and the last ends, and
    which is watched again on each new session. The server sends the keys that match, then each key that starts
    or stops matching; the keys it sent are sent back when watching again, so that it reports only the
    difference. A session whose server cannot keep the watches ends them with UnsupportedError, and one whose
    server refuses a watch again for too many patterns or keys ends it with that ServerError; a watch of the
    pattern that starts afterwards watches afresh, whatever became of the ended ones.
    """

    def __init__(
        self,
        rpc: Rpc,
        dialect: Dialect[K, E],
        *,
        namespace: str,
        action: str,
        backoff: Backoff,
        timeout: float,
        resync: float = 180.0,
    ) -> None:
        """Prepare to watch; nothing is sent until a watch starts.

        Args:
            rpc: The transport.
            dialect: How the service spells its watches.
            namespace: The namespace of the client, whose patterns spell the empty one `public`.
            action: What watching again does, for the log, completing "Could not ...".
            backoff: The delays between failed watches.
            timeout: Seconds that the end of the last watch of a pattern waits for the server to cancel it.
            resync: Seconds between renewals of every watched pattern.
        """
        self._dialect = dialect
        self._namespace = namespace
        self._shared = SharedEntries(
            _Patterns(rpc, dialect), action=action, backoff=backoff, resync=resync, timeout=timeout
        )

    @asynccontextmanager
    async def watch_pattern(self, group: str, name: str) -> AsyncGenerator[AsyncIterator[E]]:
        """Follow the keys whose group and name match the patterns while the block runs.

        Raises:
            UnsupportedError: On entering, the server has no fuzzy watch.
            NacosError: On entering, the server refused the watch or did not answer.
        """
        key = server_pattern(self._namespace, group, name)
        async with self._shared.join(key) as matches, aclosing(self._events(matches)) as events:
            yield events

    def apply_sync(self, watched: str, sync_type: str | None, changes: Iterable[tuple[str | None, str | None]]) -> None:
        """Apply a batch of `(kind, raw key)` that match a pattern, or the end of its first batches; never waits."""
        matches = self._shared.get(watched)
        if matches is None:
            return
        if sync_type == _INIT_FINISHED:
            matches.initialized = True
            return

        parsed = [(kind, self._dialect.parse(raw)) for kind, raw in changes if raw is not None]
        matches.update(
            added=[matched for kind, matched in parsed if matched is not None and kind in self._dialect.added],
            removed=[matched for kind, matched in parsed if matched is not None and kind == self._dialect.removed],
        )

    def apply_change(self, raw: str | None, kind: str | None) -> None:
        """Apply a key that started or stopped matching to every pattern it matches; never waits."""
        dialect = self._dialect
        matched = None if raw is None else dialect.parse(raw)
        if matched is None or (kind not in dialect.added and kind != dialect.removed):
            return

        group, name = dialect.names(matched.key)
        for watched, matches in self._shared.items():
            if not pattern_matches(watched, namespace=matched.namespace, group=group, name=name):
                continue
            if kind == dialect.removed:
                matches.update(removed=[matched])
            else:
                matches.update(added=[matched])

    async def serve(self, session: Session) -> NoReturn:
        """Watch the patterns on `session` until cancelled."""
        return await self._shared.serve(session)

    def close(self) -> None:
        """End the iteration of every fuzzy watch, as the client closes."""
        for matches in self._shared.values():
            matches.close()

    async def _events(self, matches: Matches[Matched[K]]) -> AsyncGenerator[E]:
        async with aclosing(matches.events()) as events:
            async for kind, matched in events:
                yield self._dialect.event(kind, matched.key)
