"""SyncLockClient, the blocking client of the Nacos lock service, and SyncLease, a lock that it holds."""

from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, AbstractContextManager, asynccontextmanager
from types import TracebackType
from typing import Self

from asyncnacos import lock
from asyncnacos.core.args import ConnectionArgs, Unpack

from .portal import Portal

__all__ = ["SyncLease", "SyncLockClient"]


class SyncLease:
    """A lock that a `SyncLockClient` holds; see `asyncnacos.lock.Lease` for when it is lost, and its limits.

    A blocking body cannot be cancelled, so losing the lease never stops the code that holds it: check `held`
    before each side effect that needs the lock.

    Attributes:
        key: The name of the lock.
    """

    def __init__(self, portal: Portal, lease: lock.Lease) -> None:
        """Hold the lease of an async client; the client makes leases, not their users."""
        self.key = lease.key
        self._portal = portal
        self._lease = lease

    @property
    def held(self) -> bool:
        """Whether the client still holds the lock: true until the lease is released or lost, or its TTL runs out.

        It says what the client knows, which is behind the server by up to the TTL when the connection is cut.
        """
        return self._lease.held

    def release(self) -> None:
        """Release the lock and stop renewing it; once released, calling again or leaving the block does nothing.

        Raises:
            LockLostError: The lease was lost, or its TTL has run out, on this call and every later one; the server
                may have given the lock to another owner.
        """
        self._portal.call(self._lease.release)

    def __repr__(self) -> str:
        return f"Sync{self._lease!r}"


class SyncLockClient:
    """A blocking client of the Nacos lock service, open while its `with` block runs.

    It runs an `asyncnacos.lock.LockClient` on an event loop in a thread of its own, which entering starts and leaving
    stops; see that class for what entering and leaving do. A blocking block cannot be interrupted, so losing a
    lease never stops the body of its block: the block only raises LockLostError when it ends, and the body
    checks `SyncLease.held` before each side effect that needs the lock. The methods may be called from several
    threads at once; called outside the block, or from a thread that runs an event loop, they raise RuntimeError.
    """

    def __init__(self, **kwargs: Unpack[ConnectionArgs]) -> None:
        """Validate the arguments; nothing starts until the client is entered.

        Args:
            **kwargs: The arguments every client takes; see `ConnectionArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range; `namespace` and
                `storage`, which the other clients take, are unknown here.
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
        """Hold a lock while the context is open; see `asyncnacos.lock.LockClient.lock`, with the same arguments.

        A blocking body cannot be cancelled: losing the lease does not stop it, and the block raises LockLostError
        when it ends. Check `SyncLease.held` before each side effect that needs the lock.
        """
        return self._portal.enter(
            lambda: _held(self._portal, self._client.lock(key, ttl=ttl, renew=renew, timeout=timeout))
        )

    def try_lock(self, key: str, *, ttl: float = 30.0, renew: bool = True) -> AbstractContextManager[SyncLease | None]:
        """Hold a lock if no other owner holds it now, else yield None; see `asyncnacos.lock.LockClient.try_lock`.

        A lost lease stops no body, as with `lock`.
        """
        return self._portal.enter(lambda: _tried(self._portal, self._client.try_lock(key, ttl=ttl, renew=renew)))

    def acquire(self, key: str, *, ttl: float = 30.0, renew: bool = True, timeout: float | None = None) -> SyncLease:
        """Return a lease of a lock, waiting for it; see `asyncnacos.lock.LockClient.acquire`, with the same arguments.

        Losing the lease stops nothing: check `SyncLease.held` before each side effect that needs the lock, and
        release the lease in a `finally`.
        """
        lease = self._portal.call(self._client.acquire, key, ttl=ttl, renew=renew, timeout=timeout)
        return SyncLease(self._portal, lease)

    def try_acquire(self, key: str, *, ttl: float = 30.0, renew: bool = True) -> SyncLease | None:
        """Return a lease of a lock if it is free now, else None; see `asyncnacos.lock.LockClient.try_acquire`."""
        lease = self._portal.call(self._client.try_acquire, key, ttl=ttl, renew=renew)
        return None if lease is None else SyncLease(self._portal, lease)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"


@asynccontextmanager
async def _held(portal: Portal, context: AbstractAsyncContextManager[lock.Lease]) -> AsyncGenerator[SyncLease]:
    async with context as lease:
        yield SyncLease(portal, lease)


@asynccontextmanager
async def _tried(
    portal: Portal, context: AbstractAsyncContextManager[lock.Lease | None]
) -> AsyncGenerator[SyncLease | None]:
    async with context as lease:
        yield None if lease is None else SyncLease(portal, lease)
