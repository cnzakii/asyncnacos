"""LockClient, the client of the Nacos lock service, and Locks, the locks it acquires."""

import uuid
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, AsyncExitStack, aclosing, asynccontextmanager
from types import TracebackType
from typing import Annotated, Any, Self

import anyio
import msgspec

from asyncnacos.core.args import ClientArgs, Settings, Unpack
from asyncnacos.core.remote import is_healthy, open_remote
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import UnavailableError, UnsupportedError
from asyncnacos.protocol import Request, Response
from asyncnacos.protocol.abilities import LOCK
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockNotificationRequest,
    LockNotificationResponse,
    LockOperation,
    LockResult,
)
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.background import background
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest
from asyncnacos.utils.single import SingleEntry

from .lease import UNSUPPORTED, Holdings, Lease, hold, operate, outcome

__all__ = ["LockClient", "Locks"]

# The mutual exclusion lock that every Nacos 3 server knows; each acquisition has an owner of its own.
_LOCK_TYPE = "NACOS_LOCK"
# A waiter asks again after each poll, which renews its place in the queue; the server keeps it there for a few polls
# more, so that a waiter that vanished without cancelling its wait stops blocking the queue soon.
_QUEUED_POLLS = 3
# The longest TTL that a server keeps a lock for, in seconds, unless its nacos.lock.max_expire_time says otherwise.
_MAX_TTL = 1800


class _Wanted(msgspec.Struct, frozen=True, kw_only=True):
    key: Annotated[str, msgspec.Meta(min_length=1)]
    ttl: Annotated[float, msgspec.Meta(ge=0.001, le=_MAX_TTL)]
    renew: bool
    timeout: Annotated[float, msgspec.Meta(gt=0)] | None = None


class _Waiter:
    """A waiting acquisition: whether the server said that it may now succeed, and the session it is queued on."""

    def __init__(self) -> None:
        self.woken = anyio.Event()
        self.queued: Holdings | None = None


class Locks:
    """The locks of a client: acquiring them, renewing them while they are held, and releasing them.

    A lock belongs to the session that acquired it, see `Holdings`, which every operation on it is sent on: when
    the session ends, the server frees the lock and the lease is lost at once. Each acquisition has an owner of its
    own, so a lock is not reentrant. A waiting acquisition joins the queue of the server, which notifies the head
    of the queue when the lock is free; the waiter also asks again after each poll, which keeps its place in the
    queue, in case a notification is lost, and joins the queue again on the next session when its session ends,
    also while its request is on the way. Leaving `Locks` ends every lease and makes every waiting acquisition
    raise UnavailableError at once; the server frees the rest when the connection closes.
    """

    def __init__(
        self, rpc: Rpc, *, timeout: float, backoff: Backoff, renew_every: float = 10.0, poll: float = 5.0
    ) -> None:
        """Prepare to lock; nothing is sent until a lock is acquired.

        Args:
            rpc: The transport.
            timeout: Seconds that an acquisition waits for a session.
            backoff: The delays between failed renewals and between failed background releases.
            renew_every: The longest time between two renewals of a held lock, in seconds.
            poll: Seconds that a waiter waits for a notification before it asks again.
        """
        self._rpc = rpc
        self._timeout = timeout
        self._backoff = backoff
        self._renew_every = renew_every
        self._poll = poll
        self._holdings: Latest[Holdings | None] = Latest(None)
        self._waits: set[anyio.CancelScope] = set()
        self._waiters: dict[str, _Waiter] = {}
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        await self._stack.enter_async_context(background(each_session, self._rpc, self._follow))
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        holdings = self._holdings.value
        self._holdings.publish(None)
        self._holdings.close()
        if holdings is not None:
            holdings.end("the client closed")
        for wait in self._waits:
            wait.cancel()
        await self._stack.__aexit__(exc_type, exc, traceback)

    @asynccontextmanager
    async def lock(
        self, key: str, ttl: float, *, renew: bool = True, timeout: float | None = None
    ) -> AsyncGenerator[Lease]:
        """Hold a lock while the block runs, waiting until it is free or `timeout` passes; see `LockClient.lock`."""
        # The limit covers the acquisition, a wait for a session included, never the block. Reaching it leaves the
        # queue in the background, as any cancellation does.
        with anyio.fail_after(timeout):
            await self._check()
            lease = await self._wait(_instance(key, ttl))
        async with hold(lease, renew_every=self._renew_every, backoff=self._backoff, renew=renew):
            yield lease

    @asynccontextmanager
    async def try_lock(self, key: str, ttl: float, *, renew: bool = True) -> AsyncGenerator[Lease | None]:
        """Hold a lock while the block runs if it is free now; see `LockClient.try_lock`."""
        await self._check()
        lease = await self._try(_instance(key, ttl))
        if lease is None:
            yield None
            return

        async with hold(lease, renew_every=self._renew_every, backoff=self._backoff, renew=renew):
            yield lease

    def notified(self, owner: str) -> None:
        """Wake the waiting acquisition of `owner`, which the server says may now succeed."""
        if (waiter := self._waiters.get(owner)) is not None:
            waiter.woken.set()

    async def _follow(self, session: Session) -> None:
        holdings = Holdings(self._rpc, session, backoff=self._backoff)
        self._holdings.publish(holdings)
        try:
            await holdings.serve()
        finally:
            self._holdings.publish(None)
            holdings.end("the connection that held it closed")
            # The server dropped the waiters of the connection, which join the queue of the next one.
            for waiter in self._waiters.values():
                waiter.woken.set()

    async def _check(self) -> None:
        if not (await self._rpc.abilities()).get(LOCK, False):
            raise UnsupportedError(UNSUPPORTED)

    async def _session(self, key: str | None, excluding: Holdings | None = None) -> Holdings:
        with anyio.move_on_after(self._timeout):
            async with aclosing(aiter(self._holdings)) as values:
                async for holdings in values:
                    if holdings is not None and holdings is not excluding:
                        return holdings
            raise UnavailableError(f"The client closed while waiting for lock {key}")
        raise UnavailableError(f"No server was ready within {self._timeout} s")

    async def _ask(self, instance: LockInstance, holdings: Holdings) -> LockResult | None:
        """Ask for the lock on the session of `holdings`; None when that session failed or the holdings ended."""
        try:
            # An answer may grant the lock to a caller cancelled meanwhile, which must then release it.
            with anyio.CancelScope(shield=True):
                response = await operate(self._rpc, holdings.session, instance, LockOperation.ACQUIRE)
        except UnavailableError:
            return None
        # Holdings that ended, as the client closed meanwhile, take no lease.
        return outcome(response) if self._holdings.value is holdings else None

    async def _try(self, instance: LockInstance) -> Lease | None:
        holdings: Holdings | None = None
        while True:
            holdings = await self._session(instance.key, holdings)
            sent = anyio.current_time()
            result = await self._ask(instance, holdings)
            if result is not None:
                return self._lease(instance, holdings, sent) if result.success else None

    async def _wait(self, instance: LockInstance) -> Lease:
        owner = instance.owner or ""
        waiter = self._waiters[owner] = _Waiter()
        wait = anyio.CancelScope()
        self._waits.add(wait)
        try:
            with wait:
                return await self._queue(instance, waiter)
        finally:
            self._waits.discard(wait)
            del self._waiters[owner]
            if waiter.queued is not None:
                waiter.queued.clean_up(
                    instance, LockOperation.CANCEL_WAIT, anyio.current_time() + self._poll * _QUEUED_POLLS
                )
        raise UnavailableError(f"The client closed while waiting for lock {instance.key}")

    async def _queue(self, instance: LockInstance, waiter: _Waiter) -> Lease:
        queued = msgspec.structs.replace(instance, wait_time=round(self._poll * _QUEUED_POLLS * 1000))
        retry = msgspec.structs.replace(queued, waiter_retry=True)
        holdings: Holdings | None = None
        failed: Holdings | None = None
        head = False
        while True:
            waiter.woken = anyio.Event()
            current = await self._session(instance.key, failed)
            # Only the queue of the session that this waiter joined takes a retry; a new session has no queue yet.
            head, holdings = head and current is holdings, current
            waiter.queued = None
            sent = anyio.current_time()
            # A plain acquisition joins the queue, or renews the wait time of this waiter and keeps its place; only a
            # retry takes a free lock for the head of the queue, and it renews nothing.
            result = await self._ask(retry if head else queued, holdings)
            if result is None:
                failed = holdings
                continue
            if result.success:
                return self._lease(instance, holdings, sent)
            waiter.queued = holdings if result.wait_position >= 0 else None
            # The head of the queue retries at once, and a refused retry means that the server dropped this waiter,
            # which joins the queue again at once.
            if head != (result.wait_position == 0):
                head = not head
                continue
            with anyio.move_on_after(self._poll):
                await waiter.woken.wait()
            head = waiter.woken.is_set()

    def _lease(self, instance: LockInstance, holdings: Holdings, sent: float) -> Lease:
        return Lease(self._rpc, instance, expires=sent + (instance.expired_time or 0) / 1000, holdings=holdings)


class _Open(msgspec.Struct, frozen=True):
    rpc: Rpc
    locks: Locks


class LockClient:
    """A client of the Nacos lock service, open while its `async with` block runs.

    Locks need Nacos 3.3 or later. The server names locks by their key alone, across namespaces, and frees the
    locks of a connection when it closes: a lease lasts only as long as the connection that acquired it, see
    `Lease`, while a waiting acquisition joins the queue again on the next connection. Leaving the client loses
    every lease, which cancels the blocks still holding one, and makes every acquisition still waiting raise
    UnavailableError at once, as a request that the closing connection leaves unanswered does; closing the
    connection then frees their locks on the server. A failure of background work is logged and retried, never
    raised into the block. Calling a method outside the block raises RuntimeError.
    """

    def __init__(self, **kwargs: Unpack[ClientArgs]) -> None:
        """Validate the arguments; nothing connects until the client is entered.

        Args:
            **kwargs: The arguments every client takes; see `ClientArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range.
        """
        self._settings = Settings.from_args(**kwargs)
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
            remote = await stack.enter_async_context(open_remote("lock", settings, handle=self._handle))
            locks = await stack.enter_async_context(
                Locks(remote.rpc, timeout=settings.timeout, backoff=settings.backoff)
            )
            self._open = _Open(remote.rpc, locks)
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
                1800, the longest that a server keeps a lock.
            renew: Whether to renew the lease while the block runs. When false, the lease is lost once `ttl`
                passes after the acquisition, if the block still runs.
            timeout: The most seconds to wait for the lock, or None (the default) to wait for as long as it takes.

        Raises:
            ValueError: `key`, `ttl`, `renew` or `timeout` is invalid, on calling.
            TimeoutError: On entering, the lock was not acquired within `timeout`; the client leaves the queue of
                the server in the background.
            UnsupportedError: On entering, the server has no locks, or not those of Nacos 3.3.
            UnavailableError: On entering, no server answered within the timeout of the client, or the client
                closed while the acquisition waited.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server answered with another failure.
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
        cannot guarantee mutual exclusion; see `Lease`. Needs Nacos 3.3 or later; see `lock`.

        Args:
            key: The name of the lock, not empty.
            ttl: Seconds that the server keeps the lock after the acquisition and after each renewal; see `lock`.
            renew: Whether to renew the lease while the block runs; see `lock`.

        Raises:
            ValueError: `key`, `ttl` or `renew` is invalid, on calling.
            UnsupportedError: On entering, the server has no locks, or not those of Nacos 3.3.
            UnavailableError: On entering, no server answered within the timeout of the client, or the client
                closed meanwhile.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server answered with another failure.
            LockLostError: On leaving, the lease was lost while the block ran; see `lock`.
        """
        wanted = msgspec.convert({"key": key, "ttl": ttl, "renew": renew}, _Wanted)
        return self._opened.locks.try_lock(wanted.key, wanted.ttl, renew=wanted.renew)

    async def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return await is_healthy(self._opened.rpc, "lock")

    def __repr__(self) -> str:
        return f"LockClient(namespace={self._settings.namespace!r})"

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


def _instance(key: str, ttl: float) -> LockInstance:
    return LockInstance(key=key, expired_time=round(ttl * 1000), lock_type=_LOCK_TYPE, owner=uuid.uuid4().hex)
