"""SharedEntries under any sequence of joins, leaves, failures, held calls, session changes and waits."""

from collections.abc import Awaitable, Callable

import anyio
import anyio.lowlevel
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, consumes, invariant, precondition, rule
from support.fake_rpc import FakeRpc
from support.stateful import STATEFUL, AsyncMachine, Refusals

from asyncnacos.core.reconcile import RESYNC
from asyncnacos.core.sessions import each_session
from asyncnacos.core.shared import SharedEntries
from asyncnacos.exceptions import NacosError, ServerError, UnansweredError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff

# Mostly one key, so that its users meet; the other shows that they share nothing with it.
_KEYS = st.sampled_from([1, 1, 1, 2])
_CALLS = st.sampled_from(["sync", "release"])
# Delays that the clock holds exactly, so that a retry is due at a time the machine can name.
_BACKOFF = Backoff(initial=1, maximum=4, jitter=0)
_TIMEOUT = 2.0


class _Left(Exception):
    """Raised in the block of a user that leaves by an exception."""


class _Entry:
    """The value of an entry; a later entry has a higher number. A local one opens without awaiting the server."""

    def __init__(self, key: int, number: int, local: bool) -> None:
        self.key = key
        self.number = number
        self.local = local

    def __repr__(self) -> str:
        return f"entry {self.number} of {self.key}"


class _User:
    """One `join` block: waiting until it has an entry, inside until told to leave, then leaving and out."""

    def __init__(self, key: int) -> None:
        self.key = key
        self.entry: _Entry | None = None
        self.state = "waiting"
        self.how = ""
        self.leave = anyio.Event()
        self.scope = anyio.CancelScope()


class SharedEntriesMachine(AsyncMachine):
    """A SharedEntries that follows the sessions of a FakeRpc, with a lifecycle that the machine answers.

    A sync, like a request, reaches the server after a checkpoint, on its own session. The machine answers the
    syncs of entries, and their releases, well, or fails them: it holds them until they are answered otherwise,
    refuses them, or loses the answer after the sync took effect; a sync may also end the entry it was given.
    An entry opens once a session holds it, unless it is local, as one that has failover data is.
    """

    users = Bundle("users")

    def __init__(self) -> None:
        super().__init__()
        self.server: dict[str, dict[int, _Entry]] = {}
        self.created = 0
        self.local = False
        self.opened: set[_Entry] = set()
        self.ended: set[_Entry] = set()
        self.everyone: list[_User] = []
        self.failing: dict[str, str] = {}
        self.held: dict[str, anyio.Event] = {}
        self.raised: list[NacosError] = []
        self.refusals = Refusals(RESYNC - _BACKOFF.maximum)
        # Whether nothing failed since the last `quiesce`.
        self.clean = True

        self.run(self._start())

    async def _start(self) -> None:
        self.fake = FakeRpc()
        self.shared: SharedEntries[int, _Entry] = SharedEntries(
            self, action="sync", release="release", backoff=_BACKOFF, timeout=_TIMEOUT
        )
        self.spawn(each_session, self.fake, self.shared.serve)

    @rule(target=users, key=_KEYS, local=st.booleans())
    def join(self, key: int, local: bool) -> _User:
        async def join() -> _User:
            user = _User(key)
            self.everyone.append(user)
            self.local = local
            self.spawn(self._use, user)
            return user

        return self.run(join())

    @rule(user=consumes(users), how=st.sampled_from(["normally", "by an exception", "by a cancellation"]))
    def leave(self, user: _User, how: str) -> None:
        async def leave() -> None:
            if user.state == "out":
                return
            if how == "by a cancellation" or user.state == "waiting":
                user.scope.cancel()
            else:
                user.how = how
                user.leave.set()
            user.state = "leaving"

        self.run(leave())

    @rule(key=_KEYS)
    def mark(self, key: int) -> None:
        async def mark() -> None:
            self.shared.mark(key)

        self.run(mark())

    @rule(call=_CALLS, how=st.sampled_from(["well", "held", "refused", "lost", "ends"]))
    def answer(self, call: str, how: str) -> None:
        """Answer the calls of one kind from now on: well, or as one of the failures of the machine."""
        # Only the sync of an entry can end it.
        how = "refused" if how == "ends" and call != "sync" else how

        async def answer() -> None:
            self.failing[call] = how
            if how == "held":
                self.held.setdefault(call, anyio.Event())
            elif (held := self.held.pop(call, None)) is not None:
                held.set()
            if how == "well":
                del self.failing[call]

        self.run(answer())
        self.clean = self.clean and how == "well"

    @rule()
    def connect(self) -> None:
        async def connect() -> None:
            self.server[self.fake.connect().id] = {}

        self.run(connect())
        self.refusals.clear()

    @precondition(lambda self: self.fake.session is not None)
    @rule()
    def drop(self) -> None:
        async def drop() -> None:
            self.fake.drop()

        self.run(drop())

    @rule(seconds=st.sampled_from([1.0, 4.0, RESYNC]))
    def wait(self, seconds: float) -> None:
        self.advance(seconds)

    @rule()
    def quiesce(self) -> None:
        """Once nothing fails, one interval brings the session to the entries that have users.

        That is the longest that a key waits for its next sync: one that the server kept refusing is tried again
        only then.
        """
        for call in list(self.failing):
            self.answer(call, "well")
        self.advance(RESYNC)
        self.clean = True

    @invariant()
    def the_mapping_holds_the_entries_that_have_users(self) -> None:
        """A user holds an entry from the start of its join until it leaves or a sync ends the entry."""
        using = [user for user in self.everyone if user.state == "inside" and user.entry not in self.ended]
        waiting = {user.key for user in self.everyone if user.state == "waiting"}
        assert set(self.shared) == {user.key for user in using} | waiting
        stale = [(user.entry, self.shared[user.key]) for user in using if self.shared[user.key] is not user.entry]
        assert not stale, f"Users hold an entry other than that of the mapping: {stale}"

    @invariant()
    def the_session_holds_the_entries_of_the_mapping_while_nothing_fails(self) -> None:
        session = self.fake.session
        if self.clean and session is not None:
            # But for what the server refused to release for so long that the client gave it up.
            kept = self.refusals.given_up - set(self.shared)
            holds = {key: entry for key, entry in self.server[session.id].items() if key not in kept}
            assert holds == dict(self.shared)

    # The lifecycle that the SharedEntries calls.

    def create(self, key: int) -> _Entry:
        self.created += 1
        return _Entry(key, self.created, self.local)

    async def open(self, key: int, value: _Entry, settled: Callable[[], Awaitable[None]]) -> None:
        await anyio.lowlevel.checkpoint()
        if not value.local:
            await settled()
        self.opened.add(value)

    async def sync(self, session: Session, key: int, value: _Entry | None) -> None:
        call = "release" if value is None else "sync"
        await anyio.lowlevel.checkpoint()
        if session is not self.fake.session:
            self.problem(f"A {call} of {key} was sent on {session.id} after it ended")
        if (held := self.held.get(call)) is not None:
            await held.wait()
        error = self.failing.get(call)
        if error in ("ends", "refused"):
            self.raised.append(ServerError(error, code=500))
            if value is None:
                self.refusals.refused(key, self.now)
            if error == "ends" and value is not None:
                self.ended.add(value)
                self.shared.end(key, value, self.raised[-1])
            raise self.raised[-1]
        if session is not self.fake.session:
            self.problem(f"A {call} of {key} took effect on {session.id} after it ended")
        holds = self.server[session.id]
        self.refusals.answered(key)
        if value is None:
            holds.pop(key, None)
        elif key in holds and value.number < holds[key].number:
            self.problem(f"The {value} reached {session.id} after the {holds[key]}")
        else:
            holds[key] = value
        if error == "lost":
            raise UnansweredError(error)

    async def _use(self, user: _User) -> None:
        try:
            with user.scope:
                async with self.shared.join(user.key) as entry:
                    user.entry, user.state = entry, "inside"
                    if entry not in self.opened or entry in self.ended or self.shared.get(user.key) is not entry:
                        self.problem(f"A join returned the {entry}, which was not opened or is gone")
                    await user.leave.wait()
                    if user.how == "by an exception":
                        raise _Left
        except _Left:
            pass
        except NacosError as exc:
            # Only its opening fails a join, with what the server refused it with or for want of an answer in time,
            # also for those waiting for it.
            if user.entry is not None or not (exc in self.raised or exc.message.startswith("No server answered")):
                self.problem(f"A user of {user.key} got {exc!r}")
        finally:
            user.state = "out"


SharedEntriesMachine.TestCase.settings = STATEFUL
TestSharedEntries = SharedEntriesMachine.TestCase
