"""FakeLockServer: the lock service of a Nacos 3 server, answering the requests of a FakeRpc."""

import math
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import anyio

from asyncnacos.lock.client import Locks
from asyncnacos.protocol import Request, Response
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockNotificationRequest,
    LockNotificationResponse,
    LockNotificationType,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
    LockResult,
)
from asyncnacos.utils.backoff import Backoff

from .fake_rpc import FakeRpc

__all__ = ["ABILITIES", "FakeLockServer", "connected", "open_locks"]

ABILITIES = {"lock": True}
"""The abilities of a server that has locks."""


class FakeLockServer:
    """Locks that a FakeRpc grants, queues and releases as a Nacos 3.3 server does.

    A lock has at most one owner, and belongs with its waiters to the session that sent their acquisition.
    It is not reentrant: an owner that asks again for the lock that it holds is queued behind itself.
    An acquisition with a wait time joins the queue of the lock, or keeps the place of an owner already in it,
    and keeps the owner there for that wait time; a retry renews nothing. A waiter whose wait time ran out is
    dropped once it reaches the head. While the queue is not empty, only its head acquires, by a retry. A release
    by the owner frees the lock and pushes an AVAILABLE notification to the head of the queue while `notify` is
    true; a release by another owner frees nothing and is recorded in `strays`. A renewal answers whether the
    owner holds the lock. `close_connection` frees the locks and drops the waiters of the current session, then
    ends it. While `acquiring`, `releasing` or `renewing` is not set, an acquisition, a release or a renewal waits
    for it after being recorded; all are set by default.

    Attributes:
        operations: The operation of each request received, in order.
        holders: The owner of each held lock.
        queues: The owners waiting for each lock, in order.
        expired: The owners dropped from a queue because their wait time ran out, in order.
        strays: The owners that released a lock they did not hold, in order.
        notify: Push a notification on release.
        acquiring: Lets acquisitions through.
        releasing: Lets releases through.
        renewing: Lets renewals through.
    """

    def __init__(self, rpc: FakeRpc) -> None:
        self.operations: list[LockOperation | None] = []
        self.holders: dict[str, str] = {}
        self.queues: dict[str, list[str]] = {}
        self.expired: list[str] = []
        self.strays: list[str] = []
        self.notify = True
        self.acquiring = anyio.Event()
        self.acquiring.set()
        self.releasing = anyio.Event()
        self.releasing.set()
        self.renewing = anyio.Event()
        self.renewing.set()
        self._rpc = rpc
        self._deadlines: dict[tuple[str, str], float] = {}
        self._sessions: dict[tuple[str, str], str] = {}
        rpc.answer(LockOperationRequest, self.operate)

    def close_connection(self) -> None:
        """Free the locks and drop the waiters of the current session, as the server does when it closes, and end it."""
        session = self._session()
        for key, owner in list(self.holders.items()):
            if self._sessions.get((key, owner)) == session:
                del self.holders[key]
        for key, queue in self.queues.items():
            queue[:] = [owner for owner in queue if self._sessions.get((key, owner)) != session]
        self._rpc.drop()

    async def operate(self, request: LockOperationRequest) -> LockOperationResponse:
        """Answer a request as the server does; a test that scripts some answers hands the others to it."""
        instance = request.lock_instance or LockInstance()
        key, owner, session = instance.key or "", instance.owner or "", self._session()
        self.operations.append(request.lock_operation_enum)
        match request.lock_operation_enum:
            case LockOperation.ACQUIRE:
                # An open gate answers at once, without a checkpoint, so that a test acts only after the answer.
                if not self.acquiring.is_set():
                    await self.acquiring.wait()
                return _answer(self._acquire(instance, key, owner, session))
            case LockOperation.RELEASE:
                await self.releasing.wait()
                return _answer(await self._release(key, owner))
            case LockOperation.RENEW:
                await self.renewing.wait()
                return LockOperationResponse(result=self.holders.get(key) == owner)
            case LockOperation.CANCEL_WAIT:
                if owner in (queue := self.queues.get(key, [])) and self._sessions.get((key, owner)) == session:
                    queue.remove(owner)
                return _answer(LockResult(success=True))
        raise AssertionError(f"Unexpected operation {request.lock_operation_enum}")

    def _session(self) -> str:
        return "" if self._rpc.session is None else self._rpc.session.id

    def _acquire(self, instance: LockInstance, key: str, owner: str, session: str) -> LockResult:
        queue = self.queues.setdefault(key, [])
        head = self._head(key)
        if instance.waiter_retry:
            if head != owner or self._sessions.get((key, owner)) != session:
                return LockResult(error_message="Only queue head waiter can retry")
            if key in self.holders:
                return LockResult(wait_position=0)
            queue.pop(0)
            self.holders[key] = owner
            return LockResult(success=True, reentrant_count=1)
        if head is None and key not in self.holders:
            self.holders[key] = owner
            self._sessions[key, owner] = session
            return LockResult(success=True, reentrant_count=1)
        if instance.wait_time <= 0:
            return LockResult(error_message="Lock is held by another owner")
        self._deadlines[key, owner] = anyio.current_time() + instance.wait_time / 1000
        self._sessions[key, owner] = session
        if owner not in queue:
            queue.append(owner)
        return LockResult(wait_position=queue.index(owner))

    def _head(self, key: str) -> str | None:
        queue = self.queues.setdefault(key, [])
        while queue and self._deadlines.get((key, queue[0]), math.inf) <= anyio.current_time():
            self.expired.append(queue.pop(0))
        return queue[0] if queue else None

    async def _release(self, key: str, owner: str) -> LockResult:
        if self.holders.get(key) != owner:
            self.strays.append(owner)
            return LockResult(error_message="Unlock failed: not held by this owner")
        del self.holders[key]
        if self.notify and (head := self._head(key)) is not None:
            await self._rpc.push(
                LockNotificationRequest(
                    lock_key=key,
                    lock_type="NON_REENTRANT",
                    owner=head,
                    notification_type=LockNotificationType.AVAILABLE,
                )
            )
        return LockResult(success=True)


def _answer(result: LockResult) -> LockOperationResponse:
    return LockOperationResponse(result=result.success, lock_result=result)


def connected() -> tuple[FakeRpc, FakeLockServer]:
    """Return a FakeRpc whose requests time out after 0.2 seconds, with a session to a server that has locks."""
    fake = FakeRpc(timeout=0.2)
    server = FakeLockServer(fake)
    fake.connect(abilities=ABILITIES)
    return fake, server


@asynccontextmanager
async def open_locks(fake: FakeRpc, *, poll: float = 60.0, renew_every: float = 10.0) -> AsyncGenerator[Locks]:
    """Open Locks on `fake`, which hands them the notifications of the server, with a fast backoff."""

    async def handle(request: Request[Any]) -> Response | None:
        assert isinstance(request, LockNotificationRequest)
        locks.notified(request.owner or "")
        return LockNotificationResponse()

    backoff = Backoff(initial=0.01, maximum=0.05)
    async with (
        fake.open(handle) as rpc,
        Locks(rpc, timeout=1.0, backoff=backoff, renew_every=renew_every, poll=poll) as locks,
    ):
        yield locks
