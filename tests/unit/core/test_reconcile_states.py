"""The Reconciler under any sequence of changes, failures, held syncs, session changes and waits."""

from collections.abc import Iterable, Mapping

import anyio
import anyio.lowlevel
from hypothesis import strategies as st
from hypothesis.stateful import initialize, invariant, precondition, rule
from support.fake_rpc import FakeRpc
from support.stateful import STATEFUL, AsyncMachine

from asyncnacos.core.reconcile import RESYNC, Reconciler
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import NacosError, ServerError, UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff

# Numbers, which a set holds in the same order on every run, as it does not hold strings.
_ALL = [1, 2, 3]
_KEYS = st.sampled_from(_ALL)
_CHECK = "the check"
_TARGETS = _KEYS | st.just(_CHECK)
# Delays that the clock holds exactly, so that a retry is due at a time the machine can name.
_BACKOFF = Backoff(initial=1, maximum=4, jitter=0)


class ReconcilerMachine(AsyncMachine):
    """A Reconciler that follows the sessions of a FakeRpc and syncs into a server the machine keeps.

    A wanted value is the number of the change that set it, so values only grow. A sync, like a request, reaches
    the server after a checkpoint. The machine answers the syncs of each key, and the checks, well, or fails them:
    it holds them until they are answered otherwise, refuses them, gives no answer, or loses the answer after the
    sync took effect.
    """

    def __init__(self) -> None:
        super().__init__()
        self.wanted: dict[int, int] = {}
        self.server: dict[str, dict[int, int]] = {}
        self.changes = 0
        self.failing: dict[int | str, str] = {}
        self.held: dict[int | str, anyio.Event] = {}
        # The keys that a failure, a held sync or an unnoticed loss may keep from what is wanted, until their retry.
        self.behind: set[int | str] = set()
        self.resync: float | None = None
        # Whether a sync raised UnavailableError, as when no server answers: the reconciler then waits for a backoff
        # of its own before the next sync of any key, which a wait of the longest backoff outlasts.
        self.paused = False

    @initialize(check=st.booleans(), refresh=st.booleans())
    def start(self, check: bool, refresh: bool) -> None:
        self.run(self._start(check, refresh))

    async def _start(self, check: bool, refresh: bool) -> None:
        self.fake = FakeRpc()
        self.resync = RESYNC if refresh else None
        self.reconciler = Reconciler(
            self._sync,
            self.wanted,
            action="sync",
            backoff=_BACKOFF,
            refresh=refresh,
            check=self._check if check else None,
        )
        self.spawn(each_session, self.fake, self.reconciler.serve)

    @rule(key=_KEYS)
    def change(self, key: int) -> None:
        self.changes += 1
        self.wanted[key] = self.changes
        self._mark(key)

    @rule(key=_KEYS)
    def unset(self, key: int) -> None:
        self.wanted.pop(key, None)
        self._mark(key)

    @rule(key=_KEYS)
    def mark(self, key: int) -> None:
        self._mark(key)

    @rule(key=_KEYS)
    def send(self, key: int) -> None:
        """An owner changes what is wanted of `key` and sends it itself inside `changing(key)`.

        So a block that registers does. The machine never holds such a request, and `changing` leaves one that fails
        to the reconciler.
        """
        self.changes += 1
        self.wanted[key] = self.changes

        async def send() -> None:
            self.spawn(self._send, key)

        self.run(send())
        if key not in self.failing and not self._round_may_end_early():
            self.behind.discard(key)

    @rule(key=_KEYS, told=st.booleans())
    def lose_on_the_server(self, key: int, told: bool) -> None:
        """The server drops what the session holds of `key`; a push tells the client, or the resync must find it."""
        session = self.fake.session
        if session is None or key not in self.server[session.id]:
            return
        del self.server[session.id][key]
        # Without a resync, only a mark has the key synced again.
        if told or self.resync is None:
            self._mark(key)
        else:
            self.behind.add(key)

    @rule(what=_TARGETS, how=st.sampled_from(["well", "held", "refused", "down", "lost"]))
    def answer(self, what: int | str, how: str) -> None:
        """Answer the syncs of a key, or the checks, from now on: well, or as one of the failures of the machine."""

        async def answer() -> None:
            self.failing[what] = how
            if how == "held":
                self.held.setdefault(what, anyio.Event())
            elif (held := self.held.pop(what, None)) is not None:
                held.set()
            if how == "well":
                del self.failing[what]

        self.run(answer())

    @rule()
    def connect(self) -> None:
        async def connect() -> None:
            self.server[self.fake.connect().id] = {}

        self.run(connect())
        # A new session is sent every wanted key at once, and holds nothing else.
        self.behind.clear()

    @precondition(lambda self: self.fake.session is not None)
    @rule()
    def drop(self) -> None:
        async def drop() -> None:
            self.fake.drop()

        self.run(drop())

    @rule(seconds=st.sampled_from([0.5, 1.0, 2.0, 4.0, RESYNC]))
    def wait(self, seconds: float) -> None:
        self.advance(seconds)
        if seconds >= _BACKOFF.maximum:
            self.paused = False

    @rule()
    def quiesce(self) -> None:
        """Once nothing fails, one longest backoff and one resync bring the session to what is wanted."""
        for what in list(self.failing):
            self.answer(what, "well")
        self.advance(max(_BACKOFF.maximum, self.resync or 0))
        self.paused = False
        self.behind.clear()

    @invariant()
    def the_session_holds_what_is_wanted_of_every_key_that_nothing_holds_back(self) -> None:
        """A refusal holds back its own key alone; a held sync, a failed check or no answer may hold back all."""
        if self._round_may_end_early():
            self.behind.update(_ALL)
        self.behind.update(self.failing)
        session = self.fake.session
        if session is not None:
            holds = self.server[session.id]
            due = [key for key in _ALL if key not in self.behind]
            assert {key: holds.get(key) for key in due} == {key: self.wanted.get(key) for key in due}

    def _round_may_end_early(self) -> bool:
        return self.paused or _CHECK in self.failing or not set(self.failing.values()) <= {"refused"}

    def _mark(self, key: int) -> None:
        """Mark `key`, which is synced before anything else happens unless it fails or its round may end early."""

        async def mark() -> None:
            self.reconciler.mark(key)

        self.run(mark())
        if key not in self.failing and not self._round_may_end_early():
            self.behind.discard(key)

    async def _sync(self, session: Session, key: int, value: int | None) -> None:
        await self._arrive(session, f"sync of {key}")
        if (held := self.held.get(key)) is not None:
            await held.wait()
        error = self.failing.get(key)
        # "down" and "lost" both raise UnavailableError.
        self.paused = self.paused or error in ("down", "lost")
        if error in ("refused", "down"):
            raise _error(error)
        if session is not self.fake.session:
            self.problem(f"A sync of {key} took effect on {session.id} after it ended")
        self._take(session, key, value)
        if error is not None:
            raise _error(error)

    async def _send(self, key: int) -> None:
        try:
            async with self.reconciler.changing(key):
                await anyio.lowlevel.checkpoint()
                session = self.fake.session
                if session is None:
                    raise UnavailableError("no session")
                error = self.failing.get(key)
                if error in ("refused", "down"):
                    raise _error(error)
                self._take(session, key, self.wanted.get(key))
                if error == "lost":
                    raise _error(error)
        except NacosError:
            pass

    def _take(self, session: Session, key: int, value: int | None) -> None:
        """Make `session` hold `value` of `key`, which must not be older than what it holds."""
        holds = self.server[session.id]
        if value is None:
            holds.pop(key, None)
        elif value < holds.get(key, 0):
            self.problem(f"Change {value} of {key} reached {session.id} after change {holds[key]}")
        else:
            holds[key] = value

    async def _check(self, session: Session, values: Mapping[int, int | None]) -> Iterable[int]:
        await self._arrive(session, "check")
        if (held := self.held.get(_CHECK)) is not None:
            await held.wait()
        if (error := self.failing.get(_CHECK)) is not None:
            raise _error(error)
        holds = self.server[session.id]
        return [key for key, value in values.items() if holds.get(key) != value]

    async def _arrive(self, session: Session, request: str) -> None:
        await anyio.lowlevel.checkpoint()
        if session is not self.fake.session:
            self.problem(f"A {request} was sent on {session.id} after it ended")


def _error(name: str) -> NacosError:
    return ServerError("refused", code=500) if name == "refused" else UnavailableError(name)


ReconcilerMachine.TestCase.settings = STATEFUL
TestReconciler = ReconcilerMachine.TestCase
