import threading
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from support.fake_nacos import PORT_OFFSET, FakeNacos

from asyncnacos.exceptions import LockLostError, UnavailableError
from asyncnacos.protocol import Response
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
    LockResult,
)
from asyncnacos.sync import SyncLease, SyncLockClient

_ACQUIRE, _RELEASE, _RENEW, _CANCEL_WAIT = (
    LockOperation.ACQUIRE,
    LockOperation.RELEASE,
    LockOperation.RENEW,
    LockOperation.CANCEL_WAIT,
)


class _Locks:
    """Locks that a FakeNacos grants, queues and releases, recording each operation in `operations`.

    An acquisition of a held lock joins its queue when it may wait; a renewal answers whether the owner holds the
    lock and sets `lost` when it does not; a cancelled wait sets `cancelled`.
    """

    def __init__(self, nacos: FakeNacos) -> None:
        self.holders: dict[str, str] = {}
        self.queues: dict[str, list[str]] = {}
        self.operations: list[LockOperation | None] = []
        self.lost = threading.Event()
        self.cancelled = threading.Event()
        nacos.handle(LockOperationRequest, self._operate)

    def _operate(self, request: LockOperationRequest, headers: Mapping[str, str]) -> Response:
        instance = request.lock_instance or LockInstance()
        key, owner = instance.key or "", instance.owner or ""
        self.operations.append(request.lock_operation_enum)
        match request.lock_operation_enum:
            case LockOperation.ACQUIRE:
                return _answer(self._acquire(instance, key, owner))
            case LockOperation.RENEW:
                held = self.holders.get(key) == owner
                if not held:
                    self.lost.set()
                return LockOperationResponse(result=held)
            case LockOperation.RELEASE:
                released = self.holders.get(key) == owner
                if released:
                    del self.holders[key]
                return _answer(LockResult(success=released))
            case _:
                if owner in (queue := self.queues.get(key, [])):
                    queue.remove(owner)
                self.cancelled.set()
                return _answer(LockResult(success=True))

    def _acquire(self, instance: LockInstance, key: str, owner: str) -> LockResult:
        if key not in self.holders:
            self.holders[key] = owner
            return LockResult(success=True, reentrant_count=1)
        if instance.wait_time <= 0 and not instance.waiter_retry:
            return LockResult(error_message="Lock is held by another owner")
        queue = self.queues.setdefault(key, [])
        if owner not in queue:
            queue.append(owner)
        return LockResult(wait_position=queue.index(owner))


def _answer(result: LockResult) -> LockOperationResponse:
    return LockOperationResponse(result=result.success, lock_result=result)


def _client(nacos: FakeNacos) -> SyncLockClient:
    return SyncLockClient(servers=[str(nacos.address)], grpc_port_offset=PORT_OFFSET, timeout=2.0)


def _until(condition: Callable[[], bool]) -> None:
    """Wait until `condition` holds, which another thread makes true, for at most 5 seconds."""
    deadline = time.monotonic() + 5
    while not condition():
        assert time.monotonic() < deadline, "the condition never held"
        time.sleep(0.01)


def _lose(locks: _Locks, lease: SyncLease) -> None:
    """Give the lock to another owner and wait until the client has seen it at a renewal."""
    locks.holders["k"] = "other"
    assert locks.lost.wait(5)
    _until(lambda: not lease.held)


def _hold_through_loss(client: SyncLockClient, locks: _Locks, *, then: Callable[[], None]) -> None:
    # Renewed every 0.5 s: a renewal sees the loss long before the TTL could run out.
    with client.lock("k", ttl=1.5) as lease:
        _lose(locks, lease)
        then()


def test_lock_holds_the_lock_until_it_is_released_in_the_block(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)

    with _client(nacos) as client, client.lock("k") as lease:
        holders = dict(locks.holders)
        lease.release()

    assert (lease.key, list(holders), locks.holders, locks.operations) == ("k", ["k"], {}, [_ACQUIRE, _RELEASE])


def test_acquire_holds_the_lock_until_the_lease_is_released(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)

    with _client(nacos) as client:
        lease = client.acquire("k", timeout=2.0)
        held = (lease.held, lease.key, list(locks.holders))
        lease.release()
        lease.release()

    assert (held, lease.held, locks.holders, locks.operations) == ((True, "k", ["k"]), False, {}, [_ACQUIRE, _RELEASE])


def test_try_acquire_returns_none_while_another_owner_holds_the_lock_and_a_lease_once_it_is_free(
    nacos: FakeNacos,
) -> None:
    locks = _Locks(nacos)
    locks.holders["k"] = "other"

    with _client(nacos) as client:
        refused = client.try_acquire("k")
        del locks.holders["k"]
        lease = client.try_acquire("k")
        assert lease is not None
        held = lease.held
        lease.release()

    assert (refused, held, locks.operations) == (None, True, [_ACQUIRE, _ACQUIRE, _RELEASE])


def test_losing_an_acquired_lease_turns_held_false_and_its_release_raises_lock_lost(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)

    with _client(nacos) as client:
        lease = client.acquire("k", ttl=1.5)
        _lose(locks, lease)
        with pytest.raises(LockLostError, match="Lock k was lost: the server says"):
            lease.release()

    assert (repr(lease), _RELEASE in locks.operations) == ("SyncLease('k', lost)", False)


def test_an_acquire_past_its_timeout_raises_timeout_error(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)
    locks.holders["k"] = "other"

    with _client(nacos) as client:
        with pytest.raises(TimeoutError):
            client.acquire("k", timeout=1.0)
        assert locks.cancelled.wait(5)
        with pytest.raises(ValueError, match=r"\$\.timeout"):
            client.acquire("k", timeout=0)

    assert locks.holders == {"k": "other"}


def test_losing_the_lease_lets_the_body_run_on_and_the_block_raises_conflict_on_leaving(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)
    finished: list[bool] = []

    with _client(nacos) as client, pytest.raises(LockLostError, match="Lock k was lost: the server says"):
        _hold_through_loss(client, locks, then=lambda: finished.append(True))

    assert (finished, _RELEASE in locks.operations) == ([True], False)


def test_an_exception_of_the_body_wins_over_a_lost_lease(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)

    def fail() -> None:
        raise LookupError("mine")

    with _client(nacos) as client, pytest.raises(LookupError, match="mine"):
        _hold_through_loss(client, locks, then=fail)


def test_without_renewal_the_lease_is_lost_when_its_ttl_runs_out(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)

    with (
        _client(nacos) as client,
        pytest.raises(LockLostError, match="its TTL ran out without renewal"),
        client.lock("k", ttl=0.2, renew=False) as lease,
    ):
        _until(lambda: repr(lease) == "SyncLease('k', lost)")

    assert locks.operations == [_ACQUIRE]


@pytest.mark.parametrize("method", ["acquire", "try_acquire"])
def test_an_acquired_lease_without_renewal_is_lost_when_its_ttl_runs_out(nacos: FakeNacos, method: str) -> None:
    locks = _Locks(nacos)

    with _client(nacos) as client:
        lease = getattr(client, method)("k", ttl=0.2, renew=False)
        _until(lambda: not lease.held)

    assert _ACQUIRE in locks.operations


def test_a_wait_past_the_timeout_raises_timeout_error_and_leaves_the_queue(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)
    locks.holders["k"] = "other"

    with _client(nacos) as client:
        with pytest.raises(TimeoutError), client.lock("k", timeout=1.0):
            pass
        assert locks.cancelled.wait(5)

    assert (locks.queues, locks.holders) == ({"k": []}, {"k": "other"})
    assert locks.operations[0] == _ACQUIRE
    assert _CANCEL_WAIT in locks.operations


def test_the_timeout_is_validated_on_calling(nacos: FakeNacos) -> None:
    with _client(nacos) as client, pytest.raises(ValueError, match=r"\$\.timeout"):
        client.lock("k", timeout=0)


def test_closing_the_client_makes_a_thread_waiting_for_a_lock_raise_unavailable(nacos: FakeNacos) -> None:
    locks = _Locks(nacos)
    locks.holders["k"] = "other"

    def wait(client: SyncLockClient) -> None:
        with client.lock("k"):
            pass

    with ThreadPoolExecutor(1) as executor:
        with _client(nacos) as client:
            waiting = executor.submit(wait, client)
            _until(lambda: bool(locks.queues.get("k")))
        with pytest.raises(UnavailableError, match="closed while waiting for lock k"):
            waiting.result(timeout=5)


def test_is_healthy_runs_a_health_check(nacos: FakeNacos) -> None:
    with SyncLockClient(servers=[str(nacos.address)], grpc_port_offset=PORT_OFFSET) as client:
        healthy = client.is_healthy()

    assert (healthy, "HealthCheckRequest" in nacos.received_types()) == (True, True)


def test_repr_names_the_async_client() -> None:
    assert repr(SyncLockClient(servers=["127.0.0.1"])) == "SyncLockClient(servers=StaticServers(['127.0.0.1:8848']))"


def test_the_constructor_takes_no_namespace() -> None:
    namespace: dict[str, Any] = {"namespace": "dev"}

    with pytest.raises(ValueError, match="unknown field `namespace`"):
        SyncLockClient(servers=["127.0.0.1"], **namespace)
