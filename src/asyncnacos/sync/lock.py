"""SyncLockClient, the blocking client of the Nacos lock service, and SyncLease, a lock it holds."""

from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, AbstractContextManager, asynccontextmanager
from types import TracebackType
from typing import Self

from asyncnacos import lock
from asyncnacos.core.args import ConnectionArgs, Unpack

from .portal import Portal

__all__ = ["SyncLease", "SyncLockClient"]


class SyncLease:
    """A lock held by a `SyncLockClient`; see `asyncnacos.lock.Lease` for when it is lost and for its limits.

    Losing it does not stop your code: check `held` before each step that needs the lock.

    Attributes:
        key: The name of the lock.
    """

    def __init__(self, portal: Portal, lease: lock.Lease) -> None:
        """Wrap the lease of an async client. Only the client creates leases."""
        self.key = lease.key
        self._portal = portal
        self._lease = lease

    @property
    def held(self) -> bool:
        """Whether the client still holds the lock, as far as it knows; see `asyncnacos.lock.Lease.held`."""
        return self._lease.held

    def release(self) -> None:
        """Release the lock. Releasing it again does nothing.

        Raises:
            LockLostError: The lock was lost before its release. Every later call raises this too.
        """
        self._portal.call(self._lease.release)

    def __repr__(self) -> str:
        return f"Sync{self._lease!r}"


class SyncLockClient:
    """The blocking version of `asyncnacos.lock.LockClient`, which documents the methods.

    The client works only inside its `with` block. Methods raise RuntimeError outside it, or in a thread that runs
    an event loop. Several threads can use the client at once.
    """

    def __init__(self, **kwargs: Unpack[ConnectionArgs]) -> None:
        """Check the arguments, which are those of `asyncnacos.lock.LockClient`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._client = lock.LockClient(**kwargs)
        self._portal = Portal(self._client, name="SyncLockClient")

    def __enter__(self) -> Self:
        """Start the event loop thread and connect to a server, within the timeout.

        Raises:
            RuntimeError: The client is already open, or the calling thread runs an event loop.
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
        """Hold a lock while the block runs; see `asyncnacos.lock.LockClient.lock`.

        Blocking code cannot be cancelled: if the lock is lost, LockLostError is raised only when the block ends. So
        check `SyncLease.held` before each step that needs the lock.
        """
        return self._portal.enter(
            lambda: _held(self._portal, self._client.lock(key, ttl=ttl, renew=renew, timeout=timeout))
        )

    def acquire(self, key: str, *, ttl: float = 30.0, renew: bool = True, timeout: float | None = None) -> SyncLease:
        """Wait for a lock and return its lease; see `asyncnacos.lock.LockClient.acquire`.

        Release the lease in a `finally`, and check `SyncLease.held` before each step that needs the lock.
        """
        lease = self._portal.call(self._client.acquire, key, ttl=ttl, renew=renew, timeout=timeout)
        return SyncLease(self._portal, lease)

    def try_acquire(self, key: str, *, ttl: float = 30.0, renew: bool = True) -> SyncLease | None:
        """Return a lease if the lock is free now, else None; see `asyncnacos.lock.LockClient.try_acquire`."""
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
