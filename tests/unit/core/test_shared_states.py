"""SharedEntries under any sequence of joins, leaves, failures, held calls, session changes and waits."""

import anyio
import anyio.lowlevel
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, consumes, invariant, precondition, rule
from support.fake_rpc import FakeRpc, FakeSession
from support.stateful import STATEFUL, AsyncMachine

from asyncnacos.core.sessions import each_session
from asyncnacos.core.shared import EntryFailed, SharedEntries
from asyncnacos.exceptions import NacosError, ServerError, UnavailableError
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff

# Mostly one key, so that its users meet; the other shows that they share nothing with it.
_KEYS = st.sampled_from([1, 1, 1, 2])
_CALLS = st.sampled_from(["open", "close", "sync"])
# Delays that the clock holds exactly, so that a retry is due at a time the machine can name.
_BACKOFF = Backoff(initial=1, maximum=4, jitter=0)


class _Left(Exception):
    """Raised in the block of a user that leaves by an exception."""


class _Entry:
    """The value of an entry; a later entry has a higher number."""

    def __init__(self, key: int, number: int) -> None:
        self.key = key
        self.number = number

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

    A call of the lifecycle, like a request, reaches the server after a checkpoint. The machine answers each of
    opening, closing and syncing well, or fails it: it holds the calls until they are answered otherwise, refuses
    them, or loses the answer after the call took effect; a sync may also end the entry it was given, by raising
    EntryFailed. An opening or a closing takes effect on the session that was current when it was sent, as a
    request without a session does, and is answered once the client follows that session, as a request that
    crosses a network is; a sync takes effect on its own session.
    """

    users = Bundle("users")

    def __init__(self) -> None:
        super().__init__()
        self.server: dict[str, dict[int, _Entry]] = {}
        self.followed: dict[str, anyio.Event] = {}
        self.created = 0
        self.opened: set[_Entry] = set()
        self.ended: set[_Entry] = set()
        self.everyone: list[_User] = []
        self.failing: dict[str, str] = {}
        self.held: dict[str, anyio.Event] = {}
        self.raised: list[NacosError] = []
        # Whether nothing failed since the last `quiesce`.
        self.clean = True

        self.run(self._start())

    async def _start(self) -> None:
        self.fake = FakeRpc()
        self.shared: SharedEntries[int, _Entry] = SharedEntries(
            self, action="sync", backoff=_BACKOFF, resync=None, timeout=2.0
        )
        self.spawn(each_session, self.fake, self._follow)

    async def _follow(self, session: Session) -> None:
        self.followed[session.id].set()
        await self.shared.serve(session)

    @rule(target=users, key=_KEYS)
    def join(self, key: int) -> _User:
        async def join() -> _User:
            user = _User(key)
            self.everyone.append(user)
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
        # Only a sync can end an entry.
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
            session = self.fake.connect()
            self.server[session.id] = {}
            self.followed[session.id] = anyio.Event()

        self.run(connect())

    @precondition(lambda self: self.fake.session is not None)
    @rule()
    def drop(self) -> None:
        async def drop() -> None:
            self.fake.drop()

        self.run(drop())

    @rule(seconds=st.sampled_from([1.0, 4.0]))
    def wait(self, seconds: float) -> None:
        self.advance(seconds)

    @rule()
    def quiesce(self) -> None:
        """Once nothing fails, one longest backoff brings the session to the entries that have users."""
        for call in list(self.failing):
            self.answer(call, "well")
        self.advance(_BACKOFF.maximum)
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
            assert self.server[session.id] == dict(self.shared)

    # The lifecycle that the SharedEntries calls.

    def create(self, key: int) -> _Entry:
        self.created += 1
        return _Entry(key, self.created)

    async def open(self, key: int, value: _Entry) -> None:
        session = await self._request("open")
        self._take(session, key, value)
        self._answer("open")
        self.opened.add(value)

    async def close(self, key: int, value: _Entry) -> None:
        session = await self._request("close")
        self.server[session.id].pop(key, None)
        self._answer("close")

    async def sync(self, session: Session, key: int, value: _Entry | None) -> None:
        await anyio.lowlevel.checkpoint()
        if session is not self.fake.session:
            self.problem(f"A sync of {key} was sent on {session.id} after it ended")
        if (held := self.held.get("sync")) is not None:
            await held.wait()
        error = self.failing.get("sync")
        if error == "ends" and value is not None:
            self.ended.add(value)
            raise EntryFailed
        if error == "refused":
            raise _error(error)
        if session is not self.fake.session:
            self.problem(f"A sync of {key} took effect on {session.id} after it ended")
        if value is None:
            self.server[session.id].pop(key, None)
        else:
            self._take(session, key, value)
        if error == "lost":
            raise _error(error)

    async def _request(self, call: str) -> FakeSession:
        """Send an opening or a closing on the current session, and return it once the call may take effect."""
        await anyio.lowlevel.checkpoint()
        session = self.fake.session
        if session is None:
            raise UnavailableError("no session")
        await self.followed[session.id].wait()
        if (held := self.held.get(call)) is not None:
            await held.wait()
        if self.failing.get(call) != "lost":
            self._answer(call)
        return session

    def _answer(self, call: str) -> None:
        """Raise the failure of an opening or a closing that is failing."""
        if (error := self.failing.get(call)) is not None:
            self.raised.append(_error(error))
            raise self.raised[-1]

    def _take(self, session: Session, key: int, value: _Entry) -> None:
        holds = self.server[session.id]
        if key in holds and value.number < holds[key].number:
            self.problem(f"The {value} reached {session.id} after the {holds[key]}")
        holds[key] = value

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
            # Only its opening fails a join, with the error that the opening raised, also for those waiting for it.
            if user.entry is not None or not (exc in self.raised or exc.message == "no session"):
                self.problem(f"A user of {user.key} got {exc!r}")
        finally:
            user.state = "out"


def _error(name: str) -> NacosError:
    return ServerError("refused", code=500) if name == "refused" else UnavailableError(name)


SharedEntriesMachine.TestCase.settings = STATEFUL
TestSharedEntries = SharedEntriesMachine.TestCase
