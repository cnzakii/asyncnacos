"""Lease, a lock that the client holds, hold, which keeps it for a block, and Holdings, what one session holds."""

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Literal

import anyio
import msgspec

from asyncnacos.exceptions import LockLostError, NacosError, UnavailableError, UnsupportedError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
    LockResult,
)
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.background import background
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.failure import report_failure, report_recovery

__all__ = ["UNSUPPORTED", "Holdings", "Lease", "hold", "operate", "outcome"]

_logger = logging.getLogger(__name__)

UNSUPPORTED = "The server does not support locks, which need Nacos 3.3 or later"

_ACTIONS = {LockOperation.RELEASE: "release lock", LockOperation.CANCEL_WAIT: "leave the queue of lock"}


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


class _Cleanup(msgspec.Struct, frozen=True):
    instance: LockInstance
    operation: LockOperation
    deadline: float


class Holdings:
    """What one session holds on the server: the leases acquired on it and the cleanups still due on it.

    Every operation on what the session holds is sent on that session alone, so an answer certainly came on it.
    The server frees the locks of a connection and drops its waiters when the connection closes, so a lease is
    valid only while the session that acquired it lasts, and `end` loses every lease still held. A cleanup that
    its caller cannot wait for, such as the release of a lease whose block ended by an exception, or leaving the
    queue after a cancelled wait, is sent while the session lasts, in a task of its own, so that none waits for
    another. One that gets no answer is retried with the backoff until its deadline; one that the server refuses
    is reported and dropped, since it would be refused again. Those still pending when the session ends are
    dropped, since the server undid them.

    Attributes:
        session: The session.
        leases: The leases acquired on the session and still held.
    """

    def __init__(self, rpc: Rpc, session: Session, *, backoff: Backoff, size: int = 100) -> None:
        """Prepare to hold; nothing is sent until `serve` runs.

        Args:
            rpc: The transport.
            session: The session, one that `rpc` yielded.
            backoff: The delays between the attempts of a cleanup that gets no answer.
            size: How many cleanups may wait to start; one more is dropped, and the server undoes it with the
                connection.
        """
        self.session = session
        self.leases: set[Lease] = set()
        self._rpc = rpc
        self._backoff = backoff
        self._send, self._receive = anyio.create_memory_object_stream[_Cleanup](size)

    def clean_up(self, instance: LockInstance, operation: LockOperation, deadline: float) -> None:
        """Send `operation` in the background while the session lasts, until `deadline` on the clock of AnyIO."""
        try:
            self._send.send_nowait(_Cleanup(instance, operation, deadline))
        except anyio.WouldBlock:
            _logger.warning(
                "Too many cleanups wait; dropped the request to %s %s, which the server undoes in time",
                _ACTIONS[operation],
                instance.key,
            )
        except anyio.ClosedResourceError:
            _logger.debug("Dropped the %s of lock %s with its session", operation, instance.key)

    async def serve(self) -> None:
        """Send the cleanups, each in a task of its own, until `end` or a cancellation."""
        async with anyio.create_task_group() as task_group:
            with self._receive:
                async for cleanup in self._receive:
                    task_group.start_soon(self._clean, cleanup)
            task_group.cancel_scope.cancel()

    def end(self, reason: str) -> None:
        """Lose every lease still held for `reason` and take no more cleanups; never waits."""
        self._send.close()
        for lease in list(self.leases):
            lease._lose(reason)

    async def _clean(self, cleanup: _Cleanup) -> None:
        action = f"{_ACTIONS[cleanup.operation]} {cleanup.instance.key}"
        delays = self._backoff.delays()
        while True:
            try:
                await operate(self._rpc, self.session, cleanup.instance, cleanup.operation)
            except UnavailableError as exc:
                delay = next(delays)
                if anyio.current_time() + delay >= cleanup.deadline:
                    _logger.warning("Gave up trying to %s; the server undoes it in time", action)
                    return
                report_failure(exc, action, delay)
                await anyio.sleep(delay)
            except Exception as exc:
                report_failure(exc, f"{action}; the server undoes it in time")
                return
            else:
                report_recovery()
                return


class Lease:
    """A lock that the client holds, from its acquisition until it is released or lost.

    The server keeps the lock for its TTL after the acquisition and after each renewal, and while the connection
    that acquired it stays open. Until the lease is released, the client renews it every third of the TTL, at
    most 10 seconds apart, and gives each renewal until the TTL runs out. The lease is lost when the connection
    that acquired it closes, since the server then frees the lock; when the server answers that the client no
    longer holds the lock, as after the TTL passed; when no renewal succeeded before the TTL ran out, measured
    from when the last successful one was sent; and when the client closes. A lease acquired with `renew=False`
    is never renewed, so it is also lost when its TTL runs out after the acquisition. A lost lease is never
    released.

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

    def __init__(self, rpc: Rpc, instance: LockInstance, *, expires: float, holdings: Holdings) -> None:
        """Hold a lock that the server granted to `instance`; the client makes leases, not their users.

        Args:
            rpc: The transport.
            instance: The lock and its owner, as acquired.
            expires: When the server frees the lock unless it is renewed, on the clock of AnyIO.
            holdings: What the session that acquired the lock holds, which the lease joins.
        """
        self.key = instance.key or ""
        self._rpc = rpc
        self._instance = msgspec.structs.replace(instance, wait_time=-1, waiter_retry=False)
        self._ttl = (instance.expired_time or 0) / 1000
        self._expires = expires
        self._holdings = holdings
        self._state: Literal["held", "released", "lost"] = "held"
        self._reason = ""
        self._renewal = anyio.CancelScope()
        self._guard = anyio.CancelScope()
        holdings.leases.add(self)

    @property
    def held(self) -> bool:
        """Whether the client still holds the lock: true until the lease is released or lost.

        It says what the client knows, which is behind the server by up to the TTL when the connection is cut.
        """
        return self._state == "held"

    async def release(self) -> None:
        """Release the lock and stop renewing it; calling again, or leaving the block afterwards, does nothing.

        When no server answers within the timeout, the release goes on in the background while the connection
        that acquired the lock stays open, until the lock would have expired.

        Raises:
            LockLostError: The lease was lost before; the server may have given the lock to another owner.
        """
        if self._state == "released":
            return

        lost = self._state == "lost"
        self._state = "released"
        self._renewal.cancel()
        self._holdings.leases.discard(self)
        if lost:
            # A loss reaches the block as a cancellation of its body, which is no part of the reason.
            raise LockLostError(f"Lock {self.key} was lost: {self._reason}") from None
        result: LockResult | None = None
        try:
            result = outcome(await operate(self._rpc, self._holdings.session, self._instance, LockOperation.RELEASE))
        except NacosError as exc:
            _logger.warning("Could not release lock %s; retrying in the background: %s", self.key, exc.message)
        finally:
            if result is None:
                self._holdings.clean_up(self._instance, LockOperation.RELEASE, self._expires)
        if result is not None and not result.success:
            reason = f": {result.error_message}" if result.error_message else ""
            raise LockLostError(f"Lock {self.key} was lost before its release{reason}")

    def __repr__(self) -> str:
        return f"Lease({self.key!r}, {self._state})"

    async def _keep(self, every: float, backoff: Backoff, renew: bool) -> None:
        """Renew the lock every third of its TTL, at most `every` seconds apart, until it is released or lost.

        Without `renew`, only lose the lease when its TTL runs out.
        """
        interval = min(self._ttl / 3, every)
        with self._renewal:
            if not renew:
                await anyio.sleep_until(self._expires)
                self._lose("its TTL ran out without renewal")
                return
            delay = interval
            delays = backoff.delays()
            while True:
                await anyio.sleep_until(min(anyio.current_time() + delay, self._expires))
                # Checked here, as a failure may arrive after the deadline without the scope of `_renew` cancelling it.
                if anyio.current_time() >= self._expires:
                    self._lose("no renewal succeeded within its TTL")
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
        sent = anyio.current_time()
        # The server frees the lock at the deadline whatever happens to a request still on its way.
        with anyio.move_on_at(self._expires):
            response = await operate(self._rpc, self._holdings.session, self._instance, LockOperation.RENEW)
            if response.result is True:
                self._expires = sent + self._ttl
            else:
                self._lose("the server says that this client no longer holds it")

    def _lose(self, reason: str) -> None:
        # Only a held lease can be lost: a released or lost one has left its holdings and stopped its renewal.
        self._stop(reason)
        _logger.warning("Lost lock %s: %s", self.key, reason)

    def _abandon(self, reason: str) -> None:
        if self._state != "held":
            return

        self._stop(reason)
        self._holdings.clean_up(self._instance, LockOperation.RELEASE, self._expires)

    def _stop(self, reason: str) -> None:
        self._state = "lost"
        self._reason = reason
        self._renewal.cancel()
        self._guard.cancel()
        self._holdings.leases.discard(self)


@asynccontextmanager
async def hold(lease: Lease, *, renew_every: float, backoff: Backoff, renew: bool) -> AsyncGenerator[None]:
    """Renew `lease` while the block runs, at most `renew_every` seconds apart, and release it when the block ends.

    Without `renew`, the lease is lost when its TTL runs out while the block runs. Losing the lease cancels the
    block at its next `await`, and leaving then raises LockLostError. Leaving by an exception or a cancellation
    leaves the release of a lease still held to the background of its session, and propagates it.
    """
    try:
        async with background(lease._keep, renew_every, backoff, renew):
            # Losing the lease cancels the body; the guard ends that cancellation alone, and the release below then
            # raises LockLostError.
            with lease._guard:
                yield
    except BaseException:
        lease._abandon("its block ended by an exception or a cancellation")
        raise
    await lease.release()
