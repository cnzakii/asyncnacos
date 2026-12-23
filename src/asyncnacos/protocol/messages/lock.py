"""Messages of the lock service."""

import enum
from typing import Any

import msgspec

from .base import Request, Response

__all__ = [
    "LockInstance",
    "LockNotificationRequest",
    "LockNotificationResponse",
    "LockNotificationType",
    "LockOperation",
    "LockOperationRequest",
    "LockOperationResponse",
    "LockResult",
]


class LockOperation(enum.StrEnum):
    """What a LockOperationRequest asks the server to do."""

    ACQUIRE = "ACQUIRE"
    RELEASE = "RELEASE"
    EXPIRE = "EXPIRE"
    RENEW = "RENEW"
    CANCEL_WAIT = "CANCEL_WAIT"
    CLEANUP_CONNECTION = "CLEANUP_CONNECTION"


class LockNotificationType(enum.StrEnum):
    """Why the server sent a LockNotificationRequest."""

    AVAILABLE = "AVAILABLE"
    TIMEOUT = "TIMEOUT"


class LockInstance(msgspec.Struct, frozen=True, kw_only=True, rename="camel", omit_defaults=True):
    """A lock, and the owner that holds it or asks for it.

    Attributes:
        key: The name of the lock.
        expired_time: How long the server keeps the lock unless it is renewed, in milliseconds.
        params: Extra properties of the lock.
        lock_type: The kind of lock, `NACOS_LOCK`, `REENTRANT` or `NON_REENTRANT`.
        owner: Identifies who holds the lock or asks for it.
        wait_time: How long the server keeps the owner in its queue of waiters, in milliseconds, or -1 to not wait.
        waiter_retry: Whether the owner asks again from the queue. The server then grants the lock only if the owner
            is at the head of the queue.
    """

    key: str | None = None
    expired_time: int | None = None
    params: dict[str, Any] | None = None
    lock_type: str | None = None
    owner: str | None = None
    wait_time: int = -1
    waiter_retry: bool = False


class LockResult(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """The outcome of acquiring a lock.

    Attributes:
        success: Whether the caller holds the lock.
        reentrant_count: How many times the caller holds the lock.
        wait_position: The place in the queue of waiters, or -1 when not waiting.
        error_message: Why the lock was not acquired.
    """

    success: bool = False
    reentrant_count: int = 0
    wait_position: int = -1
    error_message: str | None = None


class LockOperationResponse(Response, frozen=True):
    """The answer to a LockOperationRequest.

    Attributes:
        result: Whether the operation succeeded.
        lock_result: The outcome of an acquisition, which servers that queue waiters send.
    """

    result: bool | None = None
    lock_result: LockResult | None = None


class LockOperationRequest(Request[LockOperationResponse], frozen=True):
    """Acquires, releases or renews a lock.

    Attributes:
        lock_instance: The lock.
        lock_operation_enum: The operation.
    """

    lock_instance: LockInstance | None = None
    lock_operation_enum: LockOperation | None = None


class LockNotificationResponse(Response, frozen=True):
    """The answer to a LockNotificationRequest."""


class LockNotificationRequest(Request[LockNotificationResponse], frozen=True):
    """Pushed by the server to a waiter when its wait ended.

    Attributes:
        lock_key: The name of the lock.
        lock_type: The kind of lock.
        owner: The owner the notification is for.
        notification_type: Whether the lock became available or the wait timed out.
    """

    lock_key: str | None = None
    lock_type: str | None = None
    owner: str | None = None
    notification_type: LockNotificationType | None = None
