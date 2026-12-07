"""Lease, a lock that the client holds, hold, which keeps it for a block, and Holdings, what one session holds."""

import asyncio
import enum
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import anyio
import anyio.lowlevel
import msgspec

from asyncnacos.core.reconcile import Reconciler
from asyncnacos.exceptions import LockLostError, NacosError, UnansweredError, UnsupportedError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
    LockResult,
)
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.failure import report_failure, report_recovery

__all__ = ["UNSUPPORTED", "Holdings", "Lease", "Undo", "hold", "operate", "outcome"]

_logger = logging.getLogger(__name__)

UNSUPPORTED = "The server does not support locks, which need Nacos 3.3 or later"


class Undo(msgspec.Struct, frozen=True):
    """What the server may hold for an owner that gave up, the key under which a Reconciler takes it back.

    Attributes:
        operation: What takes it back: RELEASE for a lock, CANCEL_WAIT for a place in the queue.
        instance: The lock and the owner.
    """

    operation: LockOperation
    instance: LockInstance

    def __repr__(self) -> str:
        return f"owner {self.instance.owner} of lock {self.instance.key} ({self.operation.value})"


async def operate(
    rpc: Rpc, session: Session, instance: LockInstance, operation: LockOperation
) -> LockOperationResponse:
    """Send one operation on the lock that `instance` names, on `session` alone; see `Rpc.request`."""
    request = LockOperationRequest(lock_instance=instance, lock_operation_enum=operation)
    return await rpc.request(request, resource=Resource(module="lock", name=instance.key or ""), session=session)


def outcome(response: LockOperationResponse) -> LockResult:
    """Return the outcome of an acquisition or a release.

    Raises:
        UnsupportedError: The response has none, as from Nacos 3.0 to 3.2, which know no owner and no queue.
    """
    if response.lock_result is None:
        raise UnsupportedError(UNSUPPORTED)
    return response.lock_result


class Holdings:
    """What the server may hold for the owners of one session: their leases, their waits and what is being undone.

    Every operation on an owner goes on the session that its acquisition was sent on, so an answer certainly came
    on it. The server frees the locks of a connection and drops its waiters when the connection closes, so `end`
    voids all of it at once: every lease still held is lost, every waiting acquisition wakes to join the queue of
    the next session, and what was being undone is forgotten with the session.

    `undo` declares that the server holds nothing for an owner that gave up, which the Reconciler of the locks
    makes true as it does any released key, by its one failure policy: a lock with a RELEASE, a place in the
    queue with a CANCEL_WAIT. The server checks both against the owner, so they change nothing when it holds
    nothing. Each is sent on its own, so that none waits for another, until the server answers it or keeps
    nothing of the owner anyway.

    Attributes:
        session: The session.
        leases: The leases acquired on the session and still held.
        waiters: The owners that may wait in the queue of the session, each with the event that wakes its
            acquisition, which a notification of the server sets, as does the end of the session.
        ended: Set once the session ended, or the client closed: the holdings then undo nothing more.
    """

    def __init__(self, session: Session, undoing: Reconciler[Undo, None]) -> None:
        """Prepare to hold; nothing is sent until `undo`.

        Args:
            session: The session.
            undoing: What takes back the locks and the places of the client, served on `session`.
        """
        self.session = session
        self.leases: set[Lease] = set()
        self.waiters: dict[str, anyio.Event] = {}
        self.ended = anyio.Event()
        self._undoing = undoing

    def undo(self, instance: LockInstance, operation: LockOperation, deadline: float) -> Undo:
        """Have `operation` sent for the owner of `instance` in the background while the session lasts; never waits.

        Args:
            instance: The lock, and the owner that may hold it or wait for it.
            operation: RELEASE or CANCEL_WAIT.
            deadline: When the server keeps nothing of the owner anyway, on the clock of AnyIO: the
                TTL after the last request that may have granted or renewed the lock was sent, or the wait time
                after the last one that may have queued the owner.

        Returns:
            What is being undone, for `undone`.
        """
        undo = Undo(operation, instance)
        if not self.ended.is_set() and anyio.current_time() < deadline:
            self._undoing.mark(undo, until=deadline)
        return undo

    async def undone(self, *undos: Undo) -> None:
        """Return once the server did each of `undos`, or keeps nothing of it anyway.

        That is when the Reconciler gave it up, when its deadline passed and when the session ended.
        """
        for undo in undos:
            await self._undoing.settled(undo, patient=True)

    def end(self, reason: str) -> None:
        """Lose every lease still held for `reason` and wake every waiter; never waits."""
        self.ended.set()
        for lease in list(self.leases):
            lease._lose(reason)
        for woken in self.waiters.values():
            woken.set()


class _LeaseState(enum.Enum):
    """Whether a lease is held; LOST is final, and RELEASED turns LOST only when the server answers its release
    that the client did not hold the lock any more."""

    HELD = "held"
    RELEASED = "released"
    LOST = "lost"


class Lease:
    """A lock that the client holds, from its acquisition until it is released or lost.

    The server keeps the lock for its TTL after the acquisition and after each renewal, and while the connection
    that acquired it stays open. Until the lease is released, the client renews it every third of the TTL, at
    most 10 seconds apart, and gives each renewal until the TTL runs out. The lease is lost when the connection
    that acquired it closes, since the server then frees the lock; when the server answers that the client no
    longer holds the lock, as after the TTL passed; when no renewal succeeded before the TTL ran out, measured
    from when the last successful one was sent; and when the client closes. A lease acquired with `renew=False`
    is never renewed, so it is also lost when its TTL runs out after the acquisition. A lost lease stays lost,
    and `release` does not release it; only when its renewals got no answer, of which one may have reached the
    server all the same, does the client have the server release the lock, in the background.

    Losing the lease of a `lock` or `try_lock` block cancels the body of the block at its next `await`, and the
    block then raises LockLostError. Losing one that `acquire` or `try_acquire` returned cancels nothing, since
    it has no block: the loss is logged, `held` turns false and `release` raises LockLostError, so check `held`
    before each side effect that needs the lock.

    The limits are those of any lock with a TTL: a body is cancelled only at an `await`, so it may run on for a
    while after the server freed the lock; what it already wrote is not undone; and a holder cut off from the
    server cannot know that it lost the lock before the connection is found dead or its TTL runs out. Nacos gives
    no fencing token, so data that two holders must never write needs an idempotent write or a version check.

    Attributes:
        key: The name of the lock.
    """

    def __init__(self, rpc: Rpc, instance: LockInstance, *, sent: float, holdings: Holdings) -> None:
        """Hold a lock that the server granted to `instance`; the client makes leases, not their users.

        Args:
            rpc: The transport.
            instance: The lock and its owner, as acquired.
            sent: When the acquisition that the server granted was sent, on the clock of AnyIO.
            holdings: What the session that acquired the lock holds, which the lease joins.
        """
        self.key = instance.key or ""
        self._rpc = rpc
        self._instance = instance
        self._ttl = (instance.expired_time or 0) / 1000
        # Both on the clock of the event loop: when the last request that may have given the lock its TTL was sent,
        # answered or not, and when the server frees the lock unless a renewal succeeds.
        self._sent = sent
        self._expires = sent + self._ttl
        self._holdings = holdings
        # The clock of the event loop, which `held` reads from any thread; that of asyncio is time.monotonic.
        self._clock = asyncio.get_running_loop().time
        self._state = _LeaseState.HELD
        self._reason = ""
        # What leaving HELD stops: the renewal, and for a loss the body of the block that holds the lease.
        self._renewal = anyio.CancelScope()
        self._guard = anyio.CancelScope()
        holdings.leases.add(self)

    @property
    def held(self) -> bool:
        """Whether the client still holds the lock: true until the lease is released or lost, or its TTL runs out.

        It turns false once the TTL has passed since the last successful renewal was sent, also before the client
        notices the loss, as while a blocking call keeps its event loop from running. It says what the client
        knows, which is behind the server by up to the TTL when the connection is cut. Any thread may read it.
        """
        return self._state is _LeaseState.HELD and self._clock() < self._expires

    async def release(self) -> None:
        """Release the lock and stop renewing it; once released, calling again or leaving the block does nothing.

        When the server does not answer within the timeout, or answers with an error, the release goes on in the
        background while the connection that acquired the lock stays open, until the lock would have expired.

        Raises:
            LockLostError: The lease was lost, its TTL has run out, or the server answers that the client did not
                hold the lock any more, on this call and every later one; the server may have given the lock to
                another owner.
        """
        if self._state is _LeaseState.HELD and not self.held:
            # Its TTL ran out before its renewal could notice, as while a blocking call kept the event loop busy.
            self._expire()
        if self._state is _LeaseState.LOST:
            # A loss reaches the block as a cancellation of its body, which is no part of the reason.
            raise LockLostError(f"Lock {self.key} was lost: {self._reason}") from None
        if self._state is _LeaseState.RELEASED:
            return

        self._leave(_LeaseState.RELEASED)
        result: LockResult | None = None
        try:
            result = outcome(await operate(self._rpc, self._holdings.session, self._instance, LockOperation.RELEASE))
        except NacosError as exc:
            _logger.warning("Could not release lock %s; retrying in the background: %s", self.key, exc.message)
        finally:
            if result is None:
                self._release_later()
        if result is not None and not result.success:
            detail = f": {result.error_message}" if result.error_message else ""
            self._leave(_LeaseState.LOST, f"the server did not hold it for this client at its release{detail}")
            raise LockLostError(f"Lock {self.key} was lost: {self._reason}")

    def __repr__(self) -> str:
        return f"Lease({self.key!r}, {self._state.value})"

    async def _keep(self, every: float, backoff: Backoff, renew: bool) -> None:
        """Renew the lock every third of its TTL, at most `every` seconds apart, until it is released or lost.

        Without `renew`, only lose the lease when its TTL runs out.
        """
        interval = min(self._ttl / 3, every)
        with self._renewal:
            if not renew:
                await anyio.sleep(max(0.0, self._expires - anyio.current_time()))
                self._expire()
                return
            delay = interval
            delays = backoff.delays()
            while True:
                await anyio.sleep(max(0.0, min(delay, self._expires - anyio.current_time())))
                # Checked here, as a failure may arrive after the deadline without the scope of `_renew` cancelling it.
                if anyio.current_time() >= self._expires:
                    self._expire()
                    return
                try:
                    await self._renew()
                except Exception as exc:
                    delay = min(next(delays), interval)
                    report_failure(exc, f"renew lock {self.key}", delay)
                else:
                    report_recovery()
                    delay = interval
                    delays = backoff.delays()

    async def _renew(self) -> None:
        """Send one renewal, which keeps the lease for its TTL or loses it, as the server answers.

        Raises:
            UnansweredError: No answer came before the TTL ran out.
            NacosError: The renewal failed otherwise; see `Rpc.request`.
        """
        sent = self._sent = anyio.current_time()
        # The server frees the lock at the deadline whatever happens to a request still on its way.
        with anyio.move_on_after(self._expires - sent):
            response = await operate(self._rpc, self._holdings.session, self._instance, LockOperation.RENEW)
            if response.result is True:
                self._expires = sent + self._ttl
            else:
                self._lose("the server says that this client no longer holds it")
            return
        raise UnansweredError(f"The renewal of lock {self.key} got no answer before its TTL ran out")

    def _lose(self, reason: str) -> None:
        # Only a held lease is lost: one that left HELD has left its holdings and stopped its renewal.
        self._leave(_LeaseState.LOST, reason)
        _logger.warning("Lost lock %s: %s", self.key, reason)

    def _expire(self) -> None:
        """Lose the lease as its TTL ran out, and have its session release what a renewal may have left."""
        self._lose("its TTL ran out without renewal")
        self._release_later()

    def _abandon(self, reason: str) -> None:
        """Give up a lease still held, which nobody will release, and have its session release the lock."""
        if self._state is _LeaseState.HELD:
            self._leave(_LeaseState.LOST, reason)
            self._release_later()

    def _leave(self, state: _LeaseState, reason: str = "") -> None:
        """Leave for `state`, the one transition of a lease; a loss also cancels the block that holds it."""
        self._state = state
        self._reason = reason
        self._renewal.cancel()
        self._holdings.leases.discard(self)
        if state is _LeaseState.LOST:
            self._guard.cancel()

    def _release_later(self) -> None:
        # A renewal that got no answer may have given the lock its TTL again, on the server alone; without one, the
        # deadline is that of the lease, and a lease that ran out has nothing left to release.
        self._holdings.undo(self._instance, LockOperation.RELEASE, self._sent + self._ttl)


@asynccontextmanager
async def hold(lease: Lease) -> AsyncGenerator[None]:
    """Cancel the block when `lease` is lost, and release the lease when the block ends.

    Losing the lease cancels the block at its next `await`, and leaving then raises LockLostError. Leaving by an
    exception or a cancellation leaves the release of a lease still held to the background of its session, and
    propagates it. The lease is renewed by whoever keeps it, not by the block, whose cancellation from outside
    stops no renewal while a shielded body runs on.
    """
    try:
        # Losing the lease cancels the body; the guard ends that cancellation alone, and the release below then
        # raises LockLostError.
        with lease._guard:
            yield
        # A cancellation from outside that a shielded body never saw still wins over a loss.
        await anyio.lowlevel.checkpoint_if_cancelled()
    except BaseException:
        lease._abandon("its block ended by an exception or a cancellation")
        raise
    await lease.release()
