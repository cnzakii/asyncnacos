"""SyncLockClient, the blocking client of the Nacos lock service, and SyncLease, a lock that it holds."""

import math
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, AbstractContextManager, asynccontextmanager
from types import TracebackType
from typing import Annotated, Self

import anyio
import msgspec

from asyncnacos import lock
from asyncnacos.core.args import ClientArgs, Unpack

from .portal import Portal

__all__ = ["SyncLease", "SyncLockClient"]


class _Wait(msgspec.Struct, frozen=True):
    timeout: Annotated[float, msgspec.Meta(gt=0)] | None


class SyncLease:
    """A lock that a `SyncLockClient` holds; see `asyncnacos.lock.Lease` for when it is lost, and its limits.

    Attributes:
        key: The name of the lock.
    """

    def __init__(self, portal: Portal, lease: lock.Lease) -> None:
        """Hold the lease of an async client; the client makes leases, not their users."""
        self.key = lease.key
        self._portal = portal
        self._lease = lease

    def release(self) -> None:
        """Release the lock and stop renewing it; calling again, or leaving the block afterwards, does nothing.

        Raises:
            LockLostError: The lease was lost before; the server may have given the lock to another owner.
        """
        self._portal.call(self._lease.release)

    def __repr__(self) -> str:
        return f"Sync{self._lease!r}"


class SyncLockClient:
    """A blocking client of the Nacos lock service, open while its `with` block runs.

    It runs an `asyncnacos.lock.LockClient` on an event loop in a thread of its own, which entering starts and leaving
    stops; see that class for what entering and leaving do. A blocking block cannot be interrupted, so losing a
    lease never stops the body of its block: the block only raises LockLostError when it ends. The methods may be
    called from several threads at once; called outside the block, or from a thread that runs an event loop, they
    raise RuntimeError.
    """

    def __init__(self, **kwargs: Unpack[ClientArgs]) -> None:
        """Validate the arguments; nothing starts until the client is entered.

        Args:
            **kwargs: The arguments every client takes; see `ClientArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range.
        """
        self._client = lock.LockClient(**kwargs)
        self._portal = Portal(self._client, name="SyncLockClient")

    def __enter__(self) -> Self:
        """Start the event loop thread, connect and start the background work.

        Raises:
            UnavailableError: No server was ready within the timeout.
            AuthError: The server refused the credentials.
            ServerError: The login failed otherwise.
            RuntimeError: The client is open already, or the calling thread runs an event loop.
        """
        self._portal.__enter__()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self._portal.__exit__(exc_type, exc, traceback)

    def lock(
        self, key: str, *, ttl: float = 30.0, renew: bool = True, timeout: float | None = None
    ) -> AbstractContextManager[SyncLease]:
        """Hold a lock while the context is open, waiting while another owner holds it, for at most `timeout`.

        The lock is acquired, renewed and released as `asyncnacos.lock.LockClient.lock` does. Losing the lease while
        the block runs does not stop the body, which runs to its end; the block then raises LockLostError. The
        server may have given the lock to another owner meanwhile, so data that two holders must never write needs
        an idempotent write or a version check of its own; see `asyncnacos.lock.Lease` for the limits of any lock
        with a TTL. Needs Nacos 3.3 or later; see `asyncnacos.lock.LockClient.lock`.

        Args:
            key: The name of the lock, not empty.
            ttl: Seconds that the server keeps the lock after the acquisition and after each renewal, at most
                1800; see `asyncnacos.lock.LockClient.lock`.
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
                exception of the body propagates instead.
        """
        wait = msgspec.convert({"timeout": timeout}, _Wait)
        return self._portal.enter(
            lambda: _held(self._portal, self._client.lock(key, ttl=ttl, renew=renew), wait.timeout)
        )

    def try_lock(self, key: str, *, ttl: float = 30.0, renew: bool = True) -> AbstractContextManager[SyncLease | None]:
        """Hold a lock while the context is open if no other owner holds it now, without waiting.

        It yields None when another owner holds the lock or waits for it, as `asyncnacos.lock.LockClient.try_lock`
        does; otherwise it holds the lock as `lock` does, with the same limits. Needs Nacos 3.3 or later; see
        `asyncnacos.lock.LockClient.lock`.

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
        return self._portal.enter(lambda: _tried(self._portal, self._client.try_lock(key, ttl=ttl, renew=renew)))

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"


@asynccontextmanager
async def _held(
    portal: Portal, context: AbstractAsyncContextManager[lock.Lease], timeout: float | None
) -> AsyncGenerator[SyncLease]:
    # The lock holds cancel scopes open across its block, so the limit of the wait is a scope around the whole
    # block, lifted once the lock is held.
    with anyio.fail_after(timeout) as scope:
        async with context as lease:
            scope.deadline = math.inf
            yield SyncLease(portal, lease)


@asynccontextmanager
async def _tried(
    portal: Portal, context: AbstractAsyncContextManager[lock.Lease | None]
) -> AsyncGenerator[SyncLease | None]:
    async with context as lease:
        yield None if lease is None else SyncLease(portal, lease)
