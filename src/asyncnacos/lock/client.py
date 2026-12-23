"""LockClient, the client of the Nacos lock service; Locks, which acquires and keeps its locks; Acquisition, one
acquisition of a lock."""

import enum
import math
import uuid
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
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

# The type of the Java client's getNonReentrantLock, so that the two exclude each other; each acquisition has an owner
# of its own. Servers before 3.3 lack the type and refuse it.
_LOCK_TYPE = "NON_REENTRANT"
# A waiter asks again after each poll, which renews its place in the queue; the server keeps it there for a few polls
# more, so that a waiter that vanished without cancelling its wait stops blocking the queue soon.
_QUEUED_POLLS = 3
# The longest TTL that a server keeps a lock for, in seconds, unless its nacos.lock.max_expire_time says otherwise.
_MAX_TTL = 1800
_UNDO = "take back what the server may hold"


class _LockArgs(msgspec.Struct, frozen=True, kw_only=True):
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

    The state says what the server may hold for the owner:

    - JOINING sends a plain acquisition. The answer leads to GRANTED, to HEAD if the owner is first in the queue, to
      WAITING if it is behind others, or to REFUSED. An acquisition that waits goes to WAITING instead of REFUSED,
      but no Nacos 3.3 server refuses one.
    - HEAD asks again as the head of the queue. Only this request can take a free lock while others wait. The answer
      leads to GRANTED, to WAITING if the lock is still held, or to JOINING if the server dropped the owner from the
      queue.
    - WAITING waits for a notification of the server, which leads to HEAD. If none comes within the poll, it sends a
      plain acquisition as JOINING does. The owner keeps its place and its wait time.
    - ASKED is the state of every request until its outcome is known.

    A request that fails changes the state by its outcome, which is that of `Rpc.request`:

    - UnansweredError: the state stays ASKED, because the server may have done anything. The owner is given up and a
      new one starts at JOINING, since the server would queue an owner that already holds the lock behind itself.
      The new owner asks only once the old one is undone, or once the server keeps nothing of it anyway. So an
      acquisition never has more on its way than its request, or the two that undo one owner.
    - UnavailableError raised as itself: the server did nothing. The acquisition starts again on the next session.
    - AuthError, or UnsupportedError for an answer without a lock result, which no Nacos 3.3 server sends: the
      server did nothing. The state goes back to the one before, and the error reaches the caller.
    - Any other error: the state stays ASKED, and the error reaches the caller.

    A new session leads to JOINING, because the server drops the queue of a session that ended.

    When an owner ends without a lease, its session undoes in the background what the server may hold for it; see
    `Holdings.undo`. That is the lock and the place in the queue for ASKED, the place for WAITING and HEAD, and
    nothing for JOINING and REFUSED. A request that the server applies only after its undo is not undone. The lock
    then stays granted to nobody until its TTL runs out, or the place stays taken until its wait time runs out.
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
        # The holdings of the session that the owner last asked on, when it asked (AnyIO clock), and the event that
        # wakes its wait.
        self._holdings: Holdings | None = None
        self._sent = 0.0
        self._woken = anyio.Event()

    async def run(self) -> Lease | None:
        """Acquire the lock and return its lease, or None when an acquisition that does not wait is refused.

        Raises:
            UnavailableError: No session was ready within the timeout of the client. Without a wait, also when the
                acquisition did not end within that timeout: as UnansweredError if a request got no answer.
            AuthError: The server refused the permission.
            UnsupportedError: The server does not have the locks of Nacos 3.3.
            ServerError: The server answered with another failure. The session undoes what the server may have done.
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
    """The locks of a client: it acquires them, renews them while they are held, and releases them.

    A lock belongs to the session that acquired it, and every operation on it is sent on that session; see
    `Holdings`. When the session ends, the server frees the lock and the lease is lost at once. Each acquisition has
    its own owner, so a lock is not reentrant; see `Acquisition` for how it waits.

    A task of `Locks` renews every lease until it is released or lost. So cancelling a caller does not stop the
    renewal while its block still runs.

    Leaving `Locks` ends every lease, and every running acquisition raises UnavailableError at once. The server
    frees the rest when the connection closes. While a session lasts, a Reconciler takes back what an acquisition or
    a lease may have left on the server; see `Holdings.undo`.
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
        await self._stack.enter_async_context(background(each_session, self._rpc, self._serve_session))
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

    async def _serve_session(self, session: Session) -> None:
        holdings = Holdings(session, self._undoing)
        self._holdings.publish(holdings)
        try:
            await self._undoing.serve(session)
        finally:
            self._holdings.publish(None)
            holdings.end("the connection that held it closed")

    async def _undo(self, session: Session, undo: Undo, wanted: None) -> None:
        await operate(self._rpc, session, undo.instance, undo.operation)

    async def _check_supported(self) -> None:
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
            async for holdings in self._holdings:
                if holdings is not None:
                    return holdings
            raise UnavailableError("The client closed")
        if failure is None and self._holdings.value is not None:
            failure = UnavailableError(f"The time of the acquisition, {self._timeout} s, ran out before it was sent")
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
                await self._check_supported()
                return await acquisition.run()
        finally:
            self._acquiring.discard(acquiring)
        raise UnavailableError(f"The client closed while waiting for lock {key}")


class _Open(msgspec.Struct, frozen=True):
    rpc: Rpc
    locks: Locks


class LockClient:
    """A client for the distributed locks of Nacos. Needs Nacos 3.3.

    `lock` holds a lock for one block. `acquire` and `try_acquire` return a `Lease` that you release yourself.

    A key names the same lock in every namespace. `getNonReentrantLock` of the Java client uses the same locks; its
    other locks are separate.

    The client works only inside its `async with` block; outside it, methods raise RuntimeError. You can enter it
    again after the block has ended. The client reconnects by itself, but a lost connection loses its locks. Closing
    the client loses them too, and waiting calls raise UnavailableError.

    Calling Nacos or entering a block can raise UnavailableError, UnansweredError, AuthError or ServerError; see
    `asyncnacos.exceptions`.
    """

    def __init__(self, **kwargs: Unpack[ConnectionArgs]) -> None:
        """Check the arguments. The client connects when its block starts.

        Args:
            **kwargs: See `ConnectionArgs`. There is no `namespace` or `storage`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._settings = Settings.from_connection_args(**kwargs)
        self._entry = SingleEntry("LockClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect to a server, within the timeout.

        Raises:
            RuntimeError: The client is already open.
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
        """Hold a lock while the `async with` block runs.

        Entering waits until the lock is free. Locks are not reentrant, so this also waits for a lock that you hold
        yourself.

        The client renews the lock while the block runs. If the lock is lost, for example with the connection, your
        code is cancelled at its next `await` and the block raises LockLostError. Another owner may hold the lock by
        then, and Nacos gives no fencing token to stop a late write; see `Lease`.

        The lock is released when the block ends, also by an exception or a cancellation. If the wait times out or
        is cancelled, the client gives up its place. In rare cases a late request still takes the lock, which then
        stays taken until `ttl` runs out.

        Args:
            key: The name of the lock; not empty.
            ttl: Seconds that the server keeps the lock without a renewal, from 0.001 to 1800. The server silently
                shortens it to its `nacos.lock.max_expire_time` (default 1800). If the lock then expires between two
                renewals (a third of `ttl`, at most 10 seconds), two owners can hold it at once.
            renew: If false, the lock is lost `ttl` seconds after the acquisition.
            timeout: The most seconds to wait for the lock, not for the block. None waits without a limit.

        Raises:
            ValueError: An argument is invalid.
            TimeoutError: The lock was not acquired within `timeout`.
            LockLostError: The lock was lost during the block. An exception from your code is raised instead.
            UnsupportedError: The server is Nacos 2. Nacos 3.0 to 3.2 raise ServerError.
        """
        args = msgspec.convert({"key": key, "ttl": ttl, "renew": renew, "timeout": timeout}, _LockArgs)
        return self._opened.locks.lock(args.key, args.ttl, renew=args.renew, timeout=args.timeout)

    async def acquire(self, key: str, *, ttl: float = 30.0, renew: bool = True, timeout: float | None = None) -> Lease:
        """Wait for a lock and return its lease, which you release yourself.

        The client renews the lease until you release it; do that in a `finally`. Losing it does not cancel your
        code: check `Lease.held` before each step that needs the lock.

        Args:
            key: See `lock`.
            ttl: See `lock`.
            renew: See `lock`.
            timeout: See `lock`.

        Raises:
            ValueError: An argument is invalid.
            TimeoutError: The lock was not acquired within `timeout`.
            UnsupportedError: The server is Nacos 2; see `lock`.
        """
        args = msgspec.convert({"key": key, "ttl": ttl, "renew": renew, "timeout": timeout}, _LockArgs)
        return await self._opened.locks.acquire(args.key, args.ttl, renew=args.renew, timeout=args.timeout)

    async def try_acquire(self, key: str, *, ttl: float = 30.0, renew: bool = True) -> Lease | None:
        """Acquire a lock if it is free now, or return None.

        A lock that others wait for is not free. The lease works as in `acquire`.

        Args:
            key: See `lock`.
            ttl: See `lock`.
            renew: See `lock`.

        Raises:
            ValueError: An argument is invalid.
            UnsupportedError: The server is Nacos 2; see `lock`.
        """
        args = msgspec.convert({"key": key, "ttl": ttl, "renew": renew}, _LockArgs)
        return await self._opened.locks.try_acquire(args.key, args.ttl, renew=args.renew)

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
