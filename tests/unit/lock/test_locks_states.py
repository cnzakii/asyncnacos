"""Locks, their leases and their holdings under any sequence of acquisitions, failures, session changes and waits."""

import math
from contextvars import ContextVar
from typing import Any

import anyio
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, initialize, invariant, precondition, rule
from support.fake_lock import ABILITIES, FakeLockServer
from support.fake_rpc import FakeRpc
from support.stateful import STATEFUL, AsyncMachine
from support.tasks import library_tasks

from asyncnacos.exceptions import LockLostError, NacosError, ServerError, UnavailableError
from asyncnacos.lock import Lease
from asyncnacos.lock.client import Locks
from asyncnacos.protocol import Request, Response
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockNotificationRequest,
    LockNotificationResponse,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
)
from asyncnacos.utils.backoff import Backoff

_ACQUIRE, _RELEASE, _RENEW, _CANCEL_WAIT = (
    LockOperation.ACQUIRE,
    LockOperation.RELEASE,
    LockOperation.RENEW,
    LockOperation.CANCEL_WAIT,
)
_OPERATIONS = st.sampled_from([_ACQUIRE, _RELEASE, _RENEW, _CANCEL_WAIT])
_KEYS = st.sampled_from(["a", "b"])
_BLOCKS = ("lock", "try_lock")
# Times that the clock holds exactly, so that the machine can name when a deadline passes.
_REQUEST = 0.25
_TIMEOUT = 1.0
_POLL = 1.0
_BACKOFF = Backoff(initial=0.125, maximum=0.5, jitter=0)
# With these, a lease is renewed every second or every second and a half.
_RENEW_EVERY = 1.5
_TTLS = st.sampled_from([3.0, 6.0])
# Longer than a lock that nobody releases lives, a waiter that left stays queued, and a waiter then polls.
_QUIET = 8.0

# The attempt whose task sends a request, which tells the owner that `Locks` made up for it.
_ATTEMPT: ContextVar["_Attempt | None"] = ContextVar("_ATTEMPT", default=None)


class _Left(Exception):
    """Raised in a block that leaves by an exception."""


class _Attempt:
    """One acquisition: trying until it has an answer, holding its lease or in its block, leaving it, then done."""

    def __init__(
        self, entry: str, key: str, ttl: float, renew: bool, timeout: float | None, shielded: bool, limit: float
    ) -> None:
        self.entry = entry
        self.key = key
        self.ttl = ttl
        self.renew = renew
        self.timeout = timeout
        self.shielded = shielded
        # When the acquisition must have its answer, but for a request then on its way, and when it had it.
        self.limit = limit
        self.answered: float | None = None
        # When its last request for the lock was sent.
        self.asked = -math.inf
        self.owner: str | None = None
        self.owners: set[str] = set()
        self.lease: Lease | None = None
        # Whether its lease said held when last looked at, whether the test called its `release`, and whether the
        # server then answered that the client did not hold the lock any more, which loses the lease.
        self.was_held = True
        self.released = False
        self.refused = False
        self.state = "trying"
        self.how = ""
        self.leave = anyio.Event()
        self.scope = anyio.CancelScope()

    @property
    def waits(self) -> bool:
        return self.entry in ("lock", "acquire")


class LocksMachine(AsyncMachine):
    """Locks on a FakeRpc whose requests a FakeLockServer answers, behind what the machine adds to that server.

    The machine frees a lock whose TTL ran out since its acquisition or last renewal reached the server, and
    fails the requests of an operation: it holds them until the operation is answered otherwise, refuses them,
    leaves them without an answer, or loses the answer after the request took effect. It notes what the server
    told the client, to tell which requests the client may send. Each acquisition has an owner of its own, so the
    attempts are the owners that compete for a lock.
    """

    attempts = Bundle("attempts")

    def __init__(self) -> None:
        super().__init__()
        self.everything: list[_Attempt] = []
        self.failing: dict[LockOperation, str] = {}
        self.held: dict[LockOperation, anyio.Event] = {}
        # When the server frees each lock unless its owner renews it.
        self.expires: dict[str, tuple[str, float]] = {}
        # The session on which the server told each owner that it holds its lock, and the owners it then told
        # that they no longer do.
        self.granted: dict[str, str] = {}
        self.told: set[str] = set()
        # The session that each owner sent an acquisition on, and the owners whose answer reached the client: an
        # owner whose answer did not may hold the lock unknown to the client, which then releases it to be sure.
        self.asked: dict[str, str] = {}
        self.answered: set[str] = set()
        # The owners with a renewal whose answer has not reached the client: it may yet give the lock its TTL again,
        # so the client releases it after the TTL ran out too.
        self.renewing: set[str] = set()
        # The owners whose lock the server freed without telling: when its TTL ran out, or earlier by `expire`.
        self.outlived: set[str] = set()
        self.freed: dict[str, float] = {}
        # The owners whose request to leave the queue the machine failed.
        self.excused: set[str] = set()
        # The owner and the operation of each request that the client still waits for.
        self.flying: dict[int, tuple[str, LockOperation]] = {}
        self.closes = False
        self.closed_at: float | None = None
        # Whether nothing failed, no lock was freed early and a session was there since the last `quiesce`.
        self.clean = True

        self.run(self._start())

    async def _start(self) -> None:
        self.fake = FakeRpc(timeout=_REQUEST)
        self.server = FakeLockServer(self.fake)
        self.fake.answer(LockOperationRequest, self._operate)
        self.fake.connect(abilities=ABILITIES)
        self.closing = anyio.Event()
        self.spawn(self._client)

    @initialize(notifies=st.booleans(), closes=st.sampled_from([False, False, False, True]))
    def start(self, notifies: bool, closes: bool) -> None:
        """Choose whether the server tells the head of a queue that its lock is free, and whether the client closes.

        Without the notifications a waiter gets a free lock when it next asks. Few examples close the client,
        since nothing but waiting follows that.
        """
        self.server.notify = notifies
        self.closes = closes

    @precondition(lambda self: self.closed_at is None)
    @rule(
        target=attempts,
        entry=st.sampled_from(["lock", "try_lock", "acquire", "try_acquire"]),
        key=_KEYS,
        ttl=_TTLS,
        renew=st.booleans(),
        timeout=st.sampled_from([None, 0.5, 2.0]),
        shielded=st.booleans(),
    )
    def attempt(
        self, entry: str, key: str, ttl: float, renew: bool, timeout: float | None, shielded: bool
    ) -> "_Attempt":
        """Start an acquisition; the body of a shielded block runs on after a cancellation, as after a loss."""
        self._expire()
        free = key not in self.server.holders
        contended = any(other.key == key and other.state == "trying" for other in self.everything)
        # Its own timeout, or that of the client for one that does not wait, a look for a session included.
        limit = (math.inf if timeout is None else timeout) if entry in ("lock", "acquire") else _TIMEOUT

        async def start() -> _Attempt:
            attempt = _Attempt(entry, key, ttl, renew, timeout, shielded, self.now + limit)
            self.everything.append(attempt)
            self.spawn(self._attempt, attempt)
            return attempt

        attempt = self.run(start())
        if self.clean and self.fake.session is not None:
            if free and not contended:
                assert attempt.state == "holding", f"{entry} did not take the free lock {key}"
            elif not free:
                assert attempt.state == ("trying" if attempt.waits else "done"), f"{entry} of the held lock {key}"
        return attempt

    @precondition(lambda self: self.closed_at is None)
    @rule(attempt=attempts, how=st.sampled_from(["normally", "by an exception", "by a cancellation"]))
    def finish(self, attempt: "_Attempt", how: str) -> None:
        """Stop waiting, leave the block or release the lease; a cancelled release goes on in the background.

        A cancellation leaves a shielded body running: it then ends by another `finish`.
        """

        async def finish() -> None:
            if attempt.state == "trying":
                attempt.scope.cancel()
            elif attempt.state == "holding" and attempt.entry in _BLOCKS:
                if how == "by a cancellation":
                    attempt.scope.cancel()
                if how != "by a cancellation" or not attempt.shielded:
                    attempt.how, attempt.state = how, "leaving"
                    attempt.leave.set()
            elif attempt.lease is not None and attempt.entry not in _BLOCKS:
                self.spawn(self._release, attempt, attempt.lease, how == "by a cancellation")

        self.run(finish())

    @precondition(lambda self: self.closed_at is None)
    @rule(operation=_OPERATIONS, how=st.sampled_from(["well", "held", "refused", "silent", "lost"]))
    def answer(self, operation: LockOperation, how: str) -> None:
        """Answer the requests of `operation` from now on: well, or as one of the failures of the machine."""

        async def answer() -> None:
            self.failing[operation] = how
            if how == "held":
                self.held.setdefault(operation, anyio.Event())
            elif (held := self.held.pop(operation, None)) is not None:
                held.set()
            if how == "well":
                del self.failing[operation]

        self.run(answer())
        self.clean = self.clean and how == "well"

    @precondition(lambda self: self.closed_at is None)
    @rule(key=_KEYS)
    def expire(self, key: str) -> None:
        """The server frees a lock before its TTL ran out, without telling the client that holds it."""
        # No precondition on who holds what: which rules may run must not depend on the order of the tasks.
        if key in self.server.holders:
            self.freed[self.server.holders.pop(key)] = self.now
            self.clean = False

    @precondition(lambda self: self.closed_at is None)
    @rule(reconnect=st.booleans())
    def end_session(self, reconnect: bool) -> None:
        """The connection closes, which frees its locks and drops its waiters, and the next opens at once or not."""

        async def end_session() -> None:
            self.server.close_connection()
            if reconnect:
                self.fake.connect(abilities=ABILITIES)

        self.run(end_session())
        self.clean = self.clean and reconnect

    @rule(seconds=st.sampled_from([0.25, 1.0, 3.0]))
    def wait(self, seconds: float) -> None:
        self.advance(seconds)

    @precondition(lambda self: self.closed_at is None)
    @rule()
    def quiesce(self) -> None:
        """Once nothing fails and a session is there, a waiter soon holds each lock that has waiters."""
        for operation in list(self.failing):
            self.answer(operation, "well")
        if self.fake.session is None:
            self.end_session(reconnect=True)
        self.advance(_QUIET)
        if not self._waited_for() <= set(self.server.holders):
            # A lock whose TTL just ran out is free until the next waiter asks again.
            self.advance(_POLL)
        assert self._waited_for() <= set(self.server.holders), f"Waiters wait for a free lock: {self.server.queues}"
        self.clean = True

    @precondition(lambda self: self.closes and self.closed_at is None)
    @rule()
    def close(self) -> None:
        """Leave the client, which ends its leases, its waiting acquisitions and its tasks."""

        async def close() -> None:
            self.closing.set()

        async def tasks() -> list[str]:
            return library_tasks()

        self.run(close())
        self.closed_at = self.now
        assert self.run(tasks()) == []

    @invariant()
    def a_lease_is_held_only_while_the_server_holds_its_lock_for_its_owner(self) -> None:
        """So at most one owner holds a lock, but for a client that cannot know yet that the server freed its own."""
        self._expire()
        for attempt in self._with_a_lease():
            held = attempt.lease.held
            if held and self.server.holders.get(attempt.key) != attempt.owner:
                known_by = self.freed.get(attempt.owner or "", -math.inf) + attempt.ttl
                assert self.now < known_by, f"{attempt.lease!r} is not held on the server"

    @invariant()
    def a_lease_that_is_no_longer_held_is_never_held_again(self) -> None:
        """Whether it was released or lost shows in its `release`, which raises for a lost one, on every call."""
        for attempt in self._with_a_lease():
            assert attempt.was_held or not attempt.lease.held, f"{attempt.lease!r} is held again"
            attempt.was_held = attempt.lease.held

    @invariant()
    def the_loss_of_its_lease_ends_a_block(self) -> None:
        for attempt in self._with_a_lease():
            if attempt.entry in _BLOCKS and attempt.state == "holding" and not attempt.shielded:
                assert attempt.lease.held, f"The block of {attempt.lease!r} runs on"

    @invariant()
    def no_owner_stays_in_a_queue_after_its_acquisition_ended(self) -> None:
        queued = {owner for queue in self.server.queues.values() for owner in queue} - self.excused
        ended = {attempt.owner for attempt in self.everything if attempt.state != "trying"}
        assert not queued & ended, f"Left in a queue: {queued & ended}"

    @invariant()
    def an_acquisition_has_its_answer_within_its_limit(self) -> None:
        """Its own timeout, or that of the client for one that does not wait, which cuts a request on its way."""
        for attempt in self.everything:
            answered = self.now if attempt.answered is None else attempt.answered
            assert answered <= attempt.limit, f"{attempt.entry} of {attempt.key} took until {answered}"

    @invariant()
    def an_acquisition_has_no_more_than_its_request_or_what_undoes_one_owner_on_its_way(self) -> None:
        """A new owner asks only once the last one is undone, so the requests of an acquisition never add up."""
        for attempt in self.everything:
            if attempt.state == "trying":
                flying = [operation for owner, operation in self.flying.values() if owner in attempt.owners]
                assert len(flying) <= 2, f"{attempt.entry} of {attempt.key} has on their way: {flying}"

    @invariant()
    def closing_the_client_ends_every_lease_and_every_acquisition(self) -> None:
        if self.closed_at is None:
            return
        assert not [attempt.lease for attempt in self._with_a_lease() if attempt.lease.held]
        # A request on its way when the client closed is still answered, or gets no answer in time.
        if self.now - self.closed_at >= _REQUEST:
            assert not [attempt.entry for attempt in self.everything if attempt.state == "trying"]

    def teardown(self) -> None:
        # A shielded body outlasts the cancellation that stops the example.
        for attempt in self.everything:
            self.loop.call_soon(attempt.leave.set)
        super().teardown()

    def _with_a_lease(self) -> list[Any]:
        return [attempt for attempt in self.everything if attempt.lease is not None]

    def _waited_for(self) -> set[str]:
        self._expire()
        return {attempt.key for attempt in self.everything if attempt.state == "trying"}

    async def _client(self) -> None:
        async with self.fake.open(self._pushed) as rpc:
            locks = Locks(rpc, timeout=_TIMEOUT, backoff=_BACKOFF, renew_every=_RENEW_EVERY, poll=_POLL)
            async with locks as self.locks:
                await self.closing.wait()
            # The connection closes after the client, which frees what it left on the server.
            self.server.close_connection()

    async def _pushed(self, request: Request[Any]) -> Response | None:
        assert isinstance(request, LockNotificationRequest)
        self.locks.notified(request.owner or "")
        return LockNotificationResponse()

    async def _attempt(self, attempt: _Attempt) -> None:
        _ATTEMPT.set(attempt)
        key, ttl, renew, timeout = attempt.key, attempt.ttl, attempt.renew, attempt.timeout
        try:
            with attempt.scope:
                if attempt.entry == "acquire":
                    attempt.lease = await self.locks.acquire(key, ttl, renew=renew, timeout=timeout)
                elif attempt.entry == "try_acquire":
                    attempt.lease = await self.locks.try_acquire(key, ttl, renew=renew)
                elif attempt.entry == "lock":
                    async with self.locks.lock(key, ttl, renew=renew, timeout=timeout) as attempt.lease:
                        await self._body(attempt)
                else:
                    async with self.locks.try_lock(key, ttl, renew=renew) as attempt.lease:
                        if attempt.lease is not None:
                            await self._body(attempt)
        except _Left:
            pass
        except LockLostError:
            if attempt.lease is None or attempt.lease.held:
                self.problem(f"The block of {attempt.key} raised LockLostError for a lease that is held")
        except TimeoutError:
            if timeout is None or self.now < attempt.limit:
                self.problem(f"{attempt.entry} of {attempt.key} raised TimeoutError before its timeout")
        except (UnavailableError, ServerError) as exc:
            if self.clean and not self.closing.is_set():
                self.problem(f"{attempt.entry} of {attempt.key} raised {exc!r} while nothing failed")
        finally:
            if attempt.answered is None:
                attempt.answered = self.now
            leased = attempt.lease is not None and attempt.entry not in _BLOCKS
            attempt.state = "holding" if leased else "done"

    async def _body(self, attempt: _Attempt) -> None:
        attempt.state, attempt.answered = "holding", self.now
        with anyio.CancelScope(shield=attempt.shielded):
            await attempt.leave.wait()
        if attempt.how == "by an exception":
            raise _Left

    async def _release(self, attempt: _Attempt, lease: Lease, cancelled: bool) -> None:
        released, held, refused = attempt.released, lease.held, attempt.refused
        # Releasing a held lease releases it, even when the call is cancelled.
        attempt.released = released or held
        with anyio.CancelScope() as scope:
            if cancelled:
                scope.cancel()
            try:
                await lease.release()
            except LockLostError:
                # A lost lease raises on every release. A held one is lost by its release only when the server
                # freed its lock without telling and refuses the release, and it then raises on every later one.
                # A released one never raises.
                if held and attempt.owner in self.freed:
                    attempt.refused = True
                elif held or (released and not attempt.refused):
                    self.problem(f"The release of {lease!r} raised LockLostError: released {released}, held {held}")
            else:
                if (not released and not held) or refused:
                    self.problem(f"A release of {lease!r}, which was lost, raised nothing")

    def _expire(self) -> None:
        """Free the locks whose TTL ran out, as the server does, which the fake leaves to its user."""
        for key, (owner, at) in list(self.expires.items()):
            if self.now >= at:
                del self.expires[key]
                if self.server.holders.get(key) == owner:
                    del self.server.holders[key]
                    self.outlived.add(owner)

    async def _operate(self, request: LockOperationRequest) -> LockOperationResponse | NacosError:
        instance = request.lock_instance or LockInstance()
        operation = request.lock_operation_enum or _ACQUIRE
        owner = instance.owner or ""
        # The fake records a request, then answers it before awaiting anything, so the last one is this one.
        session = self.fake.sent[-1].session
        self._expire()
        attempt = _ATTEMPT.get()
        if operation is _ACQUIRE and attempt is None:
            self.problem("An acquisition was sent from a task that its caller did not start: whose owner is it?")
        elif operation is _ACQUIRE and attempt is not None:
            attempt.owner, attempt.asked = owner, self.now
            attempt.owners.add(owner)
        self.flying[id(request)] = (owner, operation)
        try:
            return await self._answer(request, instance, operation, session)
        finally:
            del self.flying[id(request)]

    async def _answer(
        self, request: LockOperationRequest, instance: LockInstance, operation: LockOperation, session: str
    ) -> LockOperationResponse | NacosError:
        key, owner = instance.key or "", instance.owner or ""
        if operation is _ACQUIRE:
            # What is unknown is the outcome of the latest acquisition of the owner, such as a poll of a waiter.
            self.asked[owner] = session
            self.answered.discard(owner)
        if operation is _RENEW:
            self.renewing.add(owner)
        if operation is _RELEASE and self.granted.get(owner) is None and self._unknown(owner, session):
            pass
        elif operation in (_RELEASE, _RENEW):
            self._must_hold(operation, key, owner, session)
        if operation is _CANCEL_WAIT and operation in self.failing:
            self.excused.add(owner)
        if (held := self.held.get(operation)) is not None:
            await held.wait()
        # What became of the operation while the request was held.
        error = self.failing.get(operation)
        if error == "silent":
            await anyio.sleep_forever()
        if error == "refused":
            return ServerError("refused", code=500)
        self._expire()
        response = await self.server.operate(request)
        self._note(operation, instance, session, response, told=error != "lost")
        if operation is _ACQUIRE and error != "lost":
            self.answered.add(owner)
        if operation is _RENEW and error != "lost":
            self.renewing.discard(owner)
        if error == "lost":
            await anyio.sleep_forever()
        return response

    def _unknown(self, owner: str, session: str) -> bool:
        """Whether `owner` sent an acquisition on `session` whose answer never reached the client."""
        return self.asked.get(owner) == session and owner not in self.answered

    def _must_hold(self, operation: LockOperation, key: str, owner: str, session: str) -> None:
        """Note a problem unless the client may believe that `owner` holds its lock on `session`."""
        if self.granted.get(owner) != session:
            self.problem(f"{operation} of {key} for an owner that never had it on {session}")
        elif owner in self.told:
            self.problem(f"{operation} of {key} after the server said that its owner no longer holds it")
        elif owner in self.outlived and not (operation is _RELEASE and owner in self.renewing):
            self.problem(f"{operation} of {key} after its TTL ran out")

    def _note(
        self,
        operation: LockOperation,
        instance: LockInstance,
        session: str,
        response: LockOperationResponse,
        told: bool,
    ) -> None:
        """Note what a request did on the server and, if its answer arrives, what that tells the client."""
        key, owner = instance.key or "", instance.owner or ""
        renewed = (owner, self.now + (instance.expired_time or 0) / 1000)
        if operation is _ACQUIRE and response.result:
            self.expires[key] = renewed
            if told:
                self.granted[owner] = session
        elif operation is _RENEW and response.result:
            self.expires[key] = renewed
        elif operation is _RELEASE and response.result:
            self.expires.pop(key, None)
        if told and (operation is _RELEASE or (operation is _RENEW and not response.result)):
            self.told.add(owner)


# The machine with the most rules takes the most examples to search.
LocksMachine.TestCase.settings = settings(STATEFUL, max_examples=max(STATEFUL.max_examples, 1000))
TestLocks = LocksMachine.TestCase


def test_a_cancelled_acquisition_whose_session_ends_before_its_request_is_answered_ends_by_its_cancellation() -> None:
    state = LocksMachine()
    try:
        state.answer(operation=_ACQUIRE, how="held")
        waiting = state.attempt(entry="acquire", key="a", ttl=3.0, renew=True, timeout=None, shielded=False)
        state.finish(attempt=waiting, how="by a cancellation")
        state.end_session(reconnect=False)
    finally:
        state.teardown()


def test_a_block_cancelled_from_outside_whose_body_runs_on_does_not_hold_its_lease_beyond_its_ttl() -> None:
    state = LocksMachine()
    try:
        block = state.attempt(entry="lock", key="a", ttl=3.0, renew=True, timeout=None, shielded=True)
        state.finish(attempt=block, how="by a cancellation")
        state.wait(seconds=3.0)
        state.a_lease_is_held_only_while_the_server_holds_its_lock_for_its_owner()
    finally:
        state.teardown()


def test_an_acquisition_without_answers_whose_undoing_the_server_refuses_still_undoes_one_owner_at_a_time() -> None:
    state = LocksMachine()
    try:
        state.answer(operation=_ACQUIRE, how="held")
        state.answer(operation=_RELEASE, how="refused")
        state.attempt(entry="lock", key="a", ttl=3.0, renew=False, timeout=None, shielded=False)
        # Long enough for a client that took a refusal for an answer to ask as three owners.
        for _ in range(4):
            state.wait(seconds=0.25)
        state.answer(operation=_RELEASE, how="held")
        state.wait(seconds=0.25)
        state.an_acquisition_has_no_more_than_its_request_or_what_undoes_one_owner_on_its_way()
    finally:
        state.teardown()
