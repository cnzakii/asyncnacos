"""LockClient, the client of the Nacos lock service, Locks, the locks it acquires, and Acquisition, how it does."""

import enum
import math
import uuid
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, AsyncExitStack, aclosing, asynccontextmanager
from types import TracebackType
from typing import Annotated, Any, Self, cast

import anyio
import anyio.lowlevel
import msgspec
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream

from asyncnacos.core.args import ConnectionArgs, Settings, Unpack
from asyncnacos.core.reconcile import Reconciler
from asyncnacos.core.remote import is_healthy, open_remote
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import AuthError, UnansweredError, UnavailableError, UnsupportedError
from asyncnacos.protocol import Request, Response
from asyncnacos.protocol.abilities import LOCK
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockNotificationRequest,
    LockNotificationResponse,
    LockOperation,
)
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.background import background
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.failure import report_failure, report_recovery
from asyncnacos.utils.latest import Latest
from asyncnacos.utils.single import SingleEntry

from .lease import UNSUPPORTED, Holdings, Lease, Undo, hold, operate, outcome

__all__ = ["Acquisition", "LockClient", "Locks"]

# The mutual exclusion lock that every Nacos 3 server knows; each acquisition has an owner of its own.
_LOCK_TYPE = "NACOS_LOCK"
# A waiter asks again after each poll, which renews its place in the queue; the server keeps it there for a few polls
# more, so that a waiter that vanished without cancelling its wait stops blocking the queue soon.
_QUEUED_POLLS = 3
# The longest TTL that a server keeps a lock for, in seconds, unless its nacos.lock.max_expire_time says otherwise.
_MAX_TTL = 1800
_UNDO = "take back what the server may hold"


class _Wanted(msgspec.Struct, frozen=True, kw_only=True):
    key: Annotated[str, msgspec.Meta(min_length=1)]
    ttl: Annotated[float, msgspec.Meta(ge=0.001, le=_MAX_TTL)]
    renew: bool
    timeout: Annotated[float, msgspec.Meta(gt=0)] | None = None


class _AcquisitionState(enum.Enum):
    """Where an acquisition stands, by what the server may hold for its owner; see `Acquisition` for the moves."""

    # The server holds nothing for the owner, which asks for the lock or, when it waits, for a place in the queue.
    JOINING = enum.auto()
    # A request is on its way or its outcome is unknown: the server may hold the lock or a place for the owner.
    ASKED = enum.auto()
    # The owner has a place in the queue, and asks again after a notification of the server or a poll.
    WAITING = enum.auto()
    # The owner is at the head of the queue, and asks for the lock as such, at once.
    HEAD = enum.auto()
    # The server holds the lock for the owner, which a lease takes over.
    GRANTED = enum.auto()
    # The lock is not free and the acquisition does not wait: it ends without a lease.
    REFUSED = enum.auto()


class Acquisition:
    """One acquisition of a lock, from its first request until the lock is granted, refused or given up.

    Its state says what the server may hold for its owner; the answers to its requests alone change it:

    - JOINING sends a plain acquisition. Granted, it is GRANTED; queued at the head, it is HEAD; queued behind
      others, it is WAITING; refused, it is REFUSED, or WAITING when it waits, which no Nacos 3.3 server refuses.
    - HEAD sends the retry of the head of the queue, which alone takes a free lock while others wait. Granted, it is
      GRANTED; still at the head of a held lock, it is WAITING; refused, as the server dropped the owner from the
      queue, it is JOINING again.
    - WAITING waits for a notification of the server, which makes it HEAD, or for the poll, after which it sends a
      plain acquisition as JOINING does, which keeps its place and its wait time.
    - Every request makes it ASKED until its outcome, which is that of `Rpc.request`. An answer moves it as above.
      UnansweredError leaves it ASKED: what the server did is unknown, so the owner is given up, and the
      acquisition goes on as JOINING with a new owner, since the server would queue an owner that already holds
      the lock behind itself. The new owner asks only once the server did what undoes the old one, or keeps
      nothing of it anyway, so an acquisition never has more on its way than its request, or the two that undo
      one owner. UnavailableError raised as itself and a refused permission changed nothing: the state is the one
      before; the first waits for the next session, the other reaches the caller. A server without the locks of
      Nacos 3.3 also reaches the caller as it is: Nacos 3.0 to 3.2 grant a lock without an owner and may have
      granted this one until its TTL, but a release there names no owner and could free the lock of another
      client, so none is sent. Any other error leaves it ASKED and reaches the caller.
    - A session other than the one that the owner asked on makes it JOINING: the server dropped the queue of a
      session that ended.

    Whenever an owner ends without a lease, by an unknown outcome, an error, a cancellation or the timeout, its
    session undoes in the background what the state says the server may hold, see `Holdings.undo`: ASKED the lock
    and the place in the queue, WAITING and HEAD the place, JOINING and REFUSED nothing. A request that the server
    applies only after the release or the cancellation meant to undo it is not undone: the lock then stays granted
    to nobody until its TTL runs out, or the place stays taken until its wait time does.
    """

    def __init__(self, locks: "Locks", key: str, ttl: float, *, wait: bool, until: float = math.inf) -> None:
        """Prepare to acquire; nothing is sent until `run`.

        Args:
            locks: The locks of the client, for their transport, sessions and settings.
            key: The name of the lock.
            ttl: Seconds that the server keeps the lock after the acquisition and after each renewal.
            wait: Whether to wait in the queue of the server while the lock is not free. Without it, the whole
                acquisition takes the timeout of the client at most, counted from here.
            until: When the caller stops waiting, on the clock of AnyIO, which cuts a request still on its way.
        """
        self._locks = locks
        self._key = key
        self._ttl = ttl
        self._wait_time = locks._poll * _QUEUED_POLLS if wait else None
        self._deadline = None if wait else anyio.current_time() + locks._timeout
        self._until = min(until, self._deadline or math.inf)
        self._owner = uuid.uuid4().hex
        self._state = _AcquisitionState.JOINING
        # The session that the owner last asked on, when on the clock of AnyIO, and what wakes its wait.
        self._holdings: Holdings | None = None
        self._sent = 0.0
        self._woken = anyio.Event()

    async def run(self) -> Lease | None:
        """Acquire the lock and return its lease, or None when an acquisition that does not wait is refused.

        Raises:
            UnavailableError: No session was ready within the timeout of the client, or, without a wait, the
                acquisition did not end within it: then UnansweredError if a request got no answer.
            AuthError: The server refused the permission.
            UnsupportedError: The server has not the locks of Nacos 3.3.
            ServerError: The server answered with another failure, after which the session undoes what the server
                may have done before.
        """
        locks = self._locks
        failure: UnavailableError | None = None
        try:
            while True:
                holdings = await locks._current_holdings(self._deadline, failure)
                if holdings is not self._holdings:
                    self._state = _AcquisitionState.JOINING
                try:
                    await self._ask(holdings)
                except UnavailableError as exc:
                    failure = exc
                    undos = self._drop_owner()
                    self._owner = uuid.uuid4().hex
                    self._state = _AcquisitionState.JOINING
                    # A caller cancelled meanwhile, as by its timeout or the end of the client, asks no more.
                    await anyio.lowlevel.checkpoint_if_cancelled()
                    report_failure(exc, f"acquire lock {self._key}, which a new owner asks for")
                    # Without a wait, the deadline bounds this wait too; the next session lookup then raises.
                    with anyio.move_on_at(self._deadline or math.inf):
                        if isinstance(exc, UnansweredError):
                            await holdings.undone(*undos)
                        else:
                            # The server did nothing because the session is over, which its holdings learn next.
                            await holdings.ended.wait()
                    continue
                failure = None
                report_recovery()
                if self._state is _AcquisitionState.GRANTED:
                    return Lease(locks._rpc, self._instance, sent=self._sent, holdings=holdings)
                if self._state is _AcquisitionState.REFUSED:
                    return None
                if self._state is _AcquisitionState.WAITING:
                    with anyio.move_on_after(locks._poll):
                        await self._woken.wait()
                    # The end of the session wakes the wait as well, and the next session then makes it JOINING.
                    if self._woken.is_set():
                        self._state = _AcquisitionState.HEAD
        finally:
            self._drop_owner()

    @property
    def _instance(self) -> LockInstance:
        return LockInstance(
            key=self._key, expired_time=round(self._ttl * 1000), lock_type=_LOCK_TYPE, owner=self._owner
        )

    async def _ask(self, holdings: Holdings) -> None:
        """Send one acquisition on the session of `holdings`, and move to the state that its answer gives.

        Raises:
            UnansweredError: No answer came in time, or the session ended meanwhile; the state stays ASKED.
            UnavailableError: The session had ended; the state is the one before.
        """
        before = self._state
        instance = msgspec.structs.replace(
            self._instance,
            wait_time=-1 if self._wait_time is None else round(self._wait_time * 1000),
            waiter_retry=before is _AcquisitionState.HEAD,
        )
        # A notification that arrives from here on wakes the wait that may follow the answer.
        self._woken = holdings.waiters[self._owner] = anyio.Event()
        self._holdings = holdings
        self._sent = anyio.current_time()
        self._state = _AcquisitionState.ASKED
        try:
            # An answer may grant the lock to a caller cancelled meanwhile, which must then release it; only the
            # time that the caller gave the acquisition cuts the request short, leaving its outcome unknown.
            with anyio.CancelScope(shield=True, deadline=self._until) as request:
                result = outcome(await operate(self._locks._rpc, holdings.session, instance, LockOperation.ACQUIRE))
        except UnansweredError:
            raise
        except (AuthError, UnsupportedError, UnavailableError):
            self._state = before
            raise
        if request.cancelled_caught:
            raise UnansweredError(f"Lock {self._key} got no answer before its acquisition ran out of time")
        if holdings.ended.is_set():
            # The server undid, with the session, whatever it answered; a client that closed takes no lease either.
            self._state = before
            raise UnavailableError(f"The session that asked for lock {self._key} ended")
        if result.success:
            self._state = _AcquisitionState.GRANTED
        elif self._wait_time is None:
            self._state = _AcquisitionState.REFUSED
        elif before is _AcquisitionState.HEAD and result.wait_position < 0:
            self._state = _AcquisitionState.JOINING
        elif before is not _AcquisitionState.HEAD and result.wait_position == 0:
            self._state = _AcquisitionState.HEAD
        else:
            self._state = _AcquisitionState.WAITING

    def _drop_owner(self) -> list[Undo]:
        """Leave the owner: have its session undo what the state says the server may hold for it, and return that."""
        holdings = self._holdings
        if holdings is None:
            return []

        holdings.waiters.pop(self._owner, None)
        undos: list[Undo] = []
        if self._state is _AcquisitionState.ASKED:
            undos.append(holdings.undo(self._instance, LockOperation.RELEASE, self._sent + self._ttl))
        if (
            self._state in (_AcquisitionState.ASKED, _AcquisitionState.WAITING, _AcquisitionState.HEAD)
            and self._wait_time is not None
        ):
            undos.append(holdings.undo(self._instance, LockOperation.CANCEL_WAIT, self._sent + self._wait_time))
        return undos


class Locks:
    """The locks of a client: acquiring them, renewing them while they are held, and releasing them.

    A lock belongs to the session that acquired it, see `Holdings`, which every operation on it is sent on: when
    the session ends, the server frees the lock and the lease is lost at once. Each acquisition has an owner of its
    own, so a lock is not reentrant; see `Acquisition` for how it waits in the queue of the server, and what it
    undoes when it ends without the lock. Every lease, of a block or not, is renewed by a task of `Locks` until
    it is released or lost, so the cancellation of a caller stops no renewal while its block still runs. Leaving
    `Locks` ends every lease and makes every acquisition still running raise UnavailableError at once; the server
    frees the rest when the connection closes. What an acquisition or a lease may have left on the server, a
    Reconciler takes back, served on each session; see `Holdings.undo`.
    """

    # The leases, each with whether to renew it, on their way to the task that keeps them.
    _renewals: MemoryObjectSendStream[tuple[Lease, bool]]

    def __init__(
        self, rpc: Rpc, *, timeout: float, backoff: Backoff, renew_every: float = 10.0, poll: float = 5.0
    ) -> None:
        """Prepare to lock; nothing is sent until a lock is acquired.

        Args:
            rpc: The transport.
            timeout: Seconds that an acquisition waits for a session, and that one without a wait takes at most.
            backoff: The delays between failed renewals, and between the attempts to undo in the background.
            renew_every: The longest time between two renewals of a held lock, in seconds.
            poll: Seconds that a waiter waits for a notification before it asks again.
        """
        self._rpc = rpc
        self._timeout = timeout
        self._backoff = backoff
        self._renew_every = renew_every
        self._poll = poll
        self._holdings: Latest[Holdings | None] = Latest(None)
        # Nothing is ever wanted of an owner that gave up: its keys are only released.
        self._undoing: Reconciler[Undo, None] = Reconciler(
            self._undo,
            {},
            action=_UNDO,
            release=_UNDO,
            backoff=backoff,
            refresh=False,
        )
        self._acquiring: set[anyio.CancelScope] = set()
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        await self._stack.enter_async_context(background(each_session, self._rpc, self._follow))
        self._renewals, leases = anyio.create_memory_object_stream[tuple[Lease, bool]](math.inf)
        self._stack.enter_context(self._renewals)
        await self._stack.enter_async_context(background(self._serve_renewals, leases))
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        holdings = self._holdings.value
        self._holdings.publish(None)
        self._holdings.close()
        if holdings is not None:
            holdings.end("the client closed")
        for acquiring in self._acquiring:
            acquiring.cancel()
        await self._stack.__aexit__(exc_type, exc, traceback)

    @asynccontextmanager
    async def lock(
        self, key: str, ttl: float, *, renew: bool = True, timeout: float | None = None
    ) -> AsyncGenerator[Lease]:
        """Hold a lock while the block runs, waiting until it is free or `timeout` passes; see `LockClient.lock`."""
        lease = await self.acquire(key, ttl, renew=renew, timeout=timeout)
        async with hold(lease):
            yield lease

    @asynccontextmanager
    async def try_lock(self, key: str, ttl: float, *, renew: bool = True) -> AsyncGenerator[Lease | None]:
        """Hold a lock while the block runs if it is free now; see `LockClient.try_lock`."""
        lease = await self.try_acquire(key, ttl, renew=renew)
        if lease is None:
            yield None
            return

        async with hold(lease):
            yield lease

    async def acquire(self, key: str, ttl: float, *, renew: bool = True, timeout: float | None = None) -> Lease:
        """Return a lease of a lock, waiting until it is free or `timeout` passes; see `LockClient.acquire`."""
        # Only an acquisition that does not wait ends without a lease.
        lease = cast(Lease, await self._acquire(key, ttl, wait=True, timeout=timeout))
        return await self._hand_over(lease, renew)

    async def try_acquire(self, key: str, ttl: float, *, renew: bool = True) -> Lease | None:
        """Return a lease of a lock if it is free now; see `LockClient.try_acquire`."""
        lease = await self._acquire(key, ttl, wait=False)
        return None if lease is None else await self._hand_over(lease, renew)

    def notified(self, owner: str) -> None:
        """Wake the waiting acquisition of `owner`, which the server says may now succeed."""
        holdings = self._holdings.value
        if holdings is not None and (woken := holdings.waiters.get(owner)) is not None:
            woken.set()

    async def _follow(self, session: Session) -> None:
        holdings = Holdings(session, self._undoing)
        self._holdings.publish(holdings)
        try:
            await self._undoing.serve(session)
        finally:
            self._holdings.publish(None)
            holdings.end("the connection that held it closed")

    async def _undo(self, session: Session, undo: Undo, wanted: None) -> None:
        await operate(self._rpc, session, undo.instance, undo.operation)

    async def _check(self) -> None:
        if not (await self._rpc.abilities()).get(LOCK, False):
            raise UnsupportedError(UNSUPPORTED)

    async def _hand_over(self, lease: Lease, renew: bool) -> Lease:
        """Have `lease` kept in the background until it is released or lost, and return it."""
        try:
            # The answer may have granted the lock to a caller cancelled meanwhile, who never gets the lease.
            await anyio.lowlevel.checkpoint_if_cancelled()
        except BaseException:
            lease._abandon("its acquisition was cancelled")
            raise
        self._renewals.send_nowait((lease, renew))
        return lease

    async def _serve_renewals(self, leases: MemoryObjectReceiveStream[tuple[Lease, bool]]) -> None:
        """Keep the leases, each in a task of its own, until cancelled."""
        async with anyio.create_task_group() as task_group:
            with leases:
                async for lease, renew in leases:
                    task_group.start_soon(lease._keep, self._renew_every, self._backoff, renew)

    async def _current_holdings(self, deadline: float | None, failure: UnavailableError | None = None) -> Holdings:
        """Return the holdings of the current session, waiting for one until `deadline`, else for the timeout.

        Raises:
            UnavailableError: No session came in time: `failure`, what the last request of the caller failed
                with, if it is given.
        """
        with anyio.move_on_at(anyio.current_time() + self._timeout if deadline is None else deadline):
            # A session that is there is found without a checkpoint, which alone notices a deadline that passed.
            await anyio.lowlevel.checkpoint_if_cancelled()
            async with aclosing(aiter(self._holdings)) as values:
                async for holdings in values:
                    if holdings is not None:
                        return holdings
            raise UnavailableError("The client closed")
        raise failure or UnavailableError(f"No server was connected within {self._timeout} s")

    async def _acquire(self, key: str, ttl: float, *, wait: bool, timeout: float | None = None) -> Lease | None:
        """Run one acquisition, for `timeout` at most, until it ends or the client closes."""
        acquiring = anyio.CancelScope()
        self._acquiring.add(acquiring)
        try:
            # The limit covers the acquisition, the check of the server and a wait for a session included, never
            # what follows it. Reaching it undoes the acquisition in the background, as any cancellation does.
            with acquiring, anyio.fail_after(timeout) as limit:
                acquisition = Acquisition(self, key, ttl, wait=wait, until=limit.deadline)
                await self._check()
                return await acquisition.run()
        finally:
            self._acquiring.discard(acquiring)
        raise UnavailableError(f"The client closed while waiting for lock {key}")


class _Open(msgspec.Struct, frozen=True):
    rpc: Rpc
    locks: Locks


class LockClient:
    """A client of the Nacos lock service, open while its `async with` block runs.

    Locks need Nacos 3.3 or later. The server names locks by their key alone, across namespaces, and the client
    keeps no local copy of them, so it takes no `namespace` and no `storage`. The server frees the locks of a
    connection when it closes: a lease lasts only as long as the connection that acquired it, see `Lease`, while
    a waiting acquisition joins the queue again on the next connection.

    `lock` and `try_lock` hold a lock for a block, which they cancel when the lock is lost; `acquire` and
    `try_acquire` return a lease that the client renews in the background until `Lease.release`, for a lock
    whose holding does not fit one block. Leaving the client loses every lease, which cancels the blocks still
    holding one, and makes every acquisition still waiting raise UnavailableError at once, as a request that the
    closing connection leaves unanswered does; closing the connection then frees their locks on the server. A
    failure of background work is logged and retried, never raised into the block. Calling a method outside the
    block raises RuntimeError.
    """

    def __init__(self, **kwargs: Unpack[ConnectionArgs]) -> None:
        """Validate the arguments; nothing connects until the client is entered.

        Args:
            **kwargs: The arguments every client takes; see `ConnectionArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range; `namespace` and
                `storage`, which the other clients take, are unknown here.
        """
        self._settings = Settings.from_connection_args(**kwargs)
        self._entry = SingleEntry("LockClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect and start the background work.

        Raises:
            UnavailableError: No server was ready within the timeout.
            AuthError: The server refused the credentials.
            ServerError: The login failed otherwise.
            RuntimeError: The client is open already.
        """
        settings = self._settings
        async with AsyncExitStack() as stack:
            stack.enter_context(self._entry)
            stack.callback(setattr, self, "_open", None)
            rpc = await stack.enter_async_context(open_remote("lock", settings, handle=self._handle))
            locks = await stack.enter_async_context(Locks(rpc, timeout=settings.timeout, backoff=settings.backoff))
            self._open = _Open(rpc, locks)
            self._stack = stack.pop_all()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self._stack.__aexit__(exc_type, exc, traceback)

    def lock(
        self, key: str, *, ttl: float = 30.0, renew: bool = True, timeout: float | None = None
    ) -> AbstractAsyncContextManager[Lease]:
        """Hold a lock while the context is open, waiting while another owner holds it, for at most `timeout`.

        The client waits in the queue of the server, which tells it when the lock is free, and asks again every
        5 seconds in case the notification is lost. `timeout` limits the wait alone, never the block; to not wait
        at all, use `try_lock`.

        A request for the lock that gets no answer within the timeout of the client, or whose connection closes,
        may have been granted all the same. The client then has the server release that lock and that place in
        the queue, in the background, and asks again as a new owner, at the end of the queue, once the server
        did both or keeps neither anyway, as when `ttl` has passed since the request. It has them released
        likewise when the wait ends by `timeout`, a cancellation or an error. A request that reaches the server
        only after that release keeps the lock from every owner until `ttl` runs out.

        A lock is not reentrant: a second `lock` of a key that the client holds waits for the first to end.
        While the block runs, the client renews the lease unless `renew` is false, and losing it, as when the
        connection that acquired it closes, cancels the body at its next `await` and makes the block raise
        LockLostError. Cancellation stops the body only at an `await`, does not undo what it already wrote, and
        a TTL cannot guarantee mutual exclusion while Nacos gives no fencing token; see `Lease`. Leaving the
        block normally releases the lock, in the background if no server answers within the timeout; leaving it
        by an exception or a cancellation leaves the release to the background at once.

        Needs Nacos 3.3 or later. On a Nacos 2 server it raises UnsupportedError before sending anything; on
        Nacos 3.0 to 3.2 it raises it on the first answer, which may already have granted the lock until its TTL
        runs out.

        Args:
            key: The name of the lock, not empty.
            ttl: Seconds that the server keeps the lock after the acquisition and after each renewal, so how long
                a holder that stopped renewing, such as one cut off from the server, keeps others waiting; at most
                1800. A server keeps a lock for its `nacos.lock.max_expire_time` at most, 1800 seconds unless
                configured, and lowers a longer `ttl` to it without saying so: the client then takes the lock
                for held longer than the server keeps it, and a limit below the time between two renewals, a
                third of `ttl` and at most 10 seconds, lets two owners hold the lock at once. Keep `ttl` within
                the limit of the server.
            renew: Whether to renew the lease while the block runs. When false, the lease is lost once `ttl`
                passes after the acquisition, if the block still runs.
            timeout: The most seconds to wait for the lock, or None (the default) to wait for as long as it takes.

        Raises:
            ValueError: `key`, `ttl`, `renew` or `timeout` is invalid, on calling.
            TimeoutError: On entering, the lock was not acquired within `timeout`, which also ends a request
                still without an answer; the client leaves the queue of the server in the background.
            UnsupportedError: On entering, the server has no locks, or not those of Nacos 3.3.
            UnavailableError: On entering, no server was connected for the timeout of the client, or the client
                closed while the acquisition waited.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server answered with another failure, which is not tried again; the
                client undoes in the background what the server may have done before it failed.
            LockLostError: On leaving, the lease was lost while the block ran; the message gives the reason. An
                exception of the body, or a cancellation from outside, propagates instead.
        """
        wanted = msgspec.convert({"key": key, "ttl": ttl, "renew": renew, "timeout": timeout}, _Wanted)
        return self._opened.locks.lock(wanted.key, wanted.ttl, renew=wanted.renew, timeout=wanted.timeout)

    def try_lock(self, key: str, *, ttl: float = 30.0, renew: bool = True) -> AbstractAsyncContextManager[Lease | None]:
        """Hold a lock while the context is open if no other owner holds it now, without waiting.

        It yields None when another owner holds the lock, or when others wait for it in the queue of the server.
        Otherwise it holds the lock as `lock` does, with the same limits: losing the lease cancels the body at
        its next `await` and makes the block raise LockLostError, what the body wrote is not undone, and a TTL
        cannot guarantee mutual exclusion; see `Lease`. A request without an answer is undone and asked again as
        `lock` does, within the timeout of the client in all. Needs Nacos 3.3 or later; see `lock`.

        Args:
            key: The name of the lock, not empty.
            ttl: Seconds that the server keeps the lock after the acquisition and after each renewal; see `lock`.
            renew: Whether to renew the lease while the block runs; see `lock`.

        Raises:
            ValueError: `key`, `ttl` or `renew` is invalid, on calling.
            UnsupportedError: On entering, the server has no locks, or not those of Nacos 3.3.
            UnavailableError: On entering, no server answered within the timeout of the client, counted from the
                call, or the client closed meanwhile; UnansweredError when a server was asked and did not answer.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server answered with another failure; see `lock`.
            LockLostError: On leaving, the lease was lost while the block ran; see `lock`.
        """
        wanted = msgspec.convert({"key": key, "ttl": ttl, "renew": renew}, _Wanted)
        return self._opened.locks.try_lock(wanted.key, wanted.ttl, renew=wanted.renew)

    async def acquire(self, key: str, *, ttl: float = 30.0, renew: bool = True, timeout: float | None = None) -> Lease:
        """Return a lease of a lock, waiting while another owner holds it, for at most `timeout`.

        It waits as `lock` does, and suits a lock whose holding does not fit one `async with` block. The client
        renews the lease in the background, unless `renew` is false, until `Lease.release` releases it, it is
        lost, or the client closes, which loses it. No block holds the lease, so losing it cancels nothing: the
        loss is logged, `Lease.held` turns false and `Lease.release` raises LockLostError. Check `held` before
        each side effect that needs the lock, and release the lease in a `finally`; the limits of a lock with a
        TTL are those that `Lease` states. Needs Nacos 3.3 or later; see `lock`.

        Args:
            key: The name of the lock, not empty.
            ttl: Seconds that the server keeps the lock after the acquisition and after each renewal; see `lock`.
            renew: Whether to renew the lease until it is released. When false, the lease is lost once `ttl`
                passes after the acquisition.
            timeout: The most seconds to wait for the lock, or None (the default) to wait for as long as it takes.

        Returns:
            The lease, held until it is released or lost.

        Raises:
            ValueError: `key`, `ttl`, `renew` or `timeout` is invalid.
            TimeoutError: The lock was not acquired within `timeout`; the client leaves the queue of the server
                in the background.
            UnsupportedError: The server has no locks, or not those of Nacos 3.3.
            UnavailableError: No server was connected for the timeout of the client, or the client closed while
                the acquisition waited.
            AuthError: The server refused the permission.
            ServerError: The server answered with another failure; see `lock`.
        """
        wanted = msgspec.convert({"key": key, "ttl": ttl, "renew": renew, "timeout": timeout}, _Wanted)
        return await self._opened.locks.acquire(wanted.key, wanted.ttl, renew=wanted.renew, timeout=wanted.timeout)

    async def try_acquire(self, key: str, *, ttl: float = 30.0, renew: bool = True) -> Lease | None:
        """Return a lease of a lock if no other owner holds it now, without waiting, else None.

        It returns None when another owner holds the lock, or when others wait for it in the queue of the
        server. Otherwise the lease is renewed, lost and released as one that `acquire` returns.

        Args:
            key: The name of the lock, not empty.
            ttl: Seconds that the server keeps the lock after the acquisition and after each renewal; see `lock`.
            renew: Whether to renew the lease until it is released; see `acquire`.

        Returns:
            The lease, held until it is released or lost, or None when the lock is not free.

        Raises:
            ValueError: `key`, `ttl` or `renew` is invalid.
            UnsupportedError: The server has no locks, or not those of Nacos 3.3.
            UnavailableError: No server answered within the timeout of the client, or the client closed
                meanwhile.
            AuthError: The server refused the permission.
            ServerError: The server answered with another failure; see `lock`.
        """
        wanted = msgspec.convert({"key": key, "ttl": ttl, "renew": renew}, _Wanted)
        return await self._opened.locks.try_acquire(wanted.key, wanted.ttl, renew=wanted.renew)

    async def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return await is_healthy(self._opened.rpc, "lock")

    def __repr__(self) -> str:
        return f"LockClient(servers={self._settings.servers!r})"

    @property
    def _opened(self) -> _Open:
        if self._open is None:
            raise RuntimeError("LockClient works only inside its async with block")
        return self._open

    async def _handle(self, request: Request[Any]) -> Response | None:
        # The server notifies only the waiters of this client, so nothing is lost before the components exist.
        if (opened := self._open) is None:
            return None
        match request:
            case LockNotificationRequest(owner=owner):
                opened.locks.notified(owner or "")
                return LockNotificationResponse()
        return None
