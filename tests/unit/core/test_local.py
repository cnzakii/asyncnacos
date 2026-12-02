import anyio
import msgspec
import pytest
from support.memory_storage import MemoryStorage
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core.local import LocalData
from asyncnacos.exceptions import AuthError, ServerError, UnavailableError
from asyncnacos.storage.base import StorageKey

pytestmark = pytest.mark.anyio

_KEY = StorageKey(module="config", namespace="", group="g", name="d")


def _failover(key: StorageKey, data: bytes) -> str:
    return f"failover:{data.decode()}"


def _local(storage: MemoryStorage | None) -> LocalData[str | None]:
    return LocalData[str | None](storage, type=str | None, failover=_failover)


async def _server() -> str:
    return "server"


async def _down() -> str:
    raise UnavailableError("down")


async def test_the_failover_data_wins_over_the_server() -> None:
    storage = MemoryStorage()
    storage.failover[_KEY] = b"local"

    async with _local(storage) as local:
        value = await local.read(_KEY, _down)

    assert (value, storage.saved) == ("failover:local", [])


async def test_what_the_server_sends_is_returned_and_saved_as_the_snapshot() -> None:
    storage = MemoryStorage()

    async with _local(storage) as local:
        value = await local.read(_KEY, _server)

    assert (value, storage.snapshots) == ("server", {_KEY: b'"server"'})


async def test_the_snapshot_is_read_when_no_server_answers() -> None:
    storage = MemoryStorage()
    storage.snapshots[_KEY] = b'"saved"'

    async with _local(storage) as local:
        value = await local.read(_KEY, _down)

    assert value == "saved"


@pytest.mark.parametrize(
    ("storage", "snapshot"),
    [pytest.param(None, None, id="no-storage"), pytest.param(MemoryStorage(), b"{", id="damaged")],
)
async def test_no_server_and_no_usable_snapshot_raises_unavailable(
    storage: MemoryStorage | None, snapshot: bytes | None
) -> None:
    if storage is not None and snapshot is not None:
        storage.snapshots[_KEY] = snapshot

    async with _local(storage) as local:
        with pytest.raises(UnavailableError, match="down"):
            await local.read(_KEY, _down)


async def test_a_server_failure_falls_back_on_the_snapshot() -> None:
    storage = MemoryStorage()
    storage.snapshots[_KEY] = b'"saved"'

    async def failing() -> str:
        raise ServerError("failing", code=500)

    async with _local(storage) as local:
        value = await local.read(_KEY, failing)

    assert value == "saved"


async def test_a_refused_permission_is_raised_even_with_a_snapshot() -> None:
    storage = MemoryStorage()
    storage.snapshots[_KEY] = b'"saved"'

    async def refused() -> str:
        raise AuthError("refused", code=403)

    async with _local(storage) as local:
        with pytest.raises(AuthError, match="refused"):
            await local.read(_KEY, refused)


async def test_remember_returns_at_once_and_the_writer_saves_the_latest_value_of_each_key() -> None:
    storage = MemoryStorage()
    storage.hold = anyio.Event()

    with anyio.fail_after(5):
        async with _local(storage) as local:
            local.remember(_KEY, "1")
            await wait_all_tasks_blocked()
            local.remember(_KEY, "2")
            local.remember(_KEY, "3")
            pending = [msgspec.json.decode(data) for _, data in storage.saved]
            storage.hold.set()

    assert pending == ["1"]
    assert "2" not in [msgspec.json.decode(data) for _, data in storage.saved]
    assert storage.snapshots == {_KEY: b'"3"'}


async def test_a_cancelled_exit_drops_the_pending_snapshots() -> None:
    storage = MemoryStorage()
    storage.hold = anyio.Event()

    with anyio.fail_after(5), anyio.CancelScope() as scope:
        async with _local(storage) as local:
            local.remember(_KEY, "1")
            await wait_all_tasks_blocked()
            local.remember(_KEY, "2")
            scope.cancel()
            await anyio.sleep_forever()

    assert ([msgspec.json.decode(data) for _, data in storage.saved], storage.snapshots) == (["1"], {})


class _BrokenStorage(MemoryStorage):
    """A Storage that breaks its contract by raising when it saves the snapshot of `_KEY`."""

    async def save_snapshot(self, key: StorageKey, data: bytes) -> None:
        if key == _KEY:
            raise LookupError("bug")
        await super().save_snapshot(key, data)


async def test_a_save_that_raises_is_logged_and_the_other_keys_are_still_saved(
    caplog: pytest.LogCaptureFixture,
) -> None:
    storage = _BrokenStorage()
    other = msgspec.structs.replace(_KEY, name="other")

    with anyio.fail_after(5):
        async with _local(storage) as local:
            local.remember(_KEY, "1")
            await wait_all_tasks_blocked()
            local.remember(other, "2")
            await wait_all_tasks_blocked()

    assert storage.snapshots == {other: b'"2"'}
    assert [record.levelname for record in caplog.records] == ["ERROR"]


async def test_a_value_equal_to_the_one_last_saved_for_its_key_is_not_saved_again() -> None:
    storage = MemoryStorage()

    with anyio.fail_after(5):
        async with _local(storage) as local:
            for value in ["1", "1", "2", "1"]:
                local.remember(_KEY, value)
                await wait_all_tasks_blocked()

    assert [msgspec.json.decode(data) for _, data in storage.saved] == ["1", "2", "1"]


class _FailingOnceStorage(MemoryStorage):
    """A Storage whose first save raises."""

    async def save_snapshot(self, key: StorageKey, data: bytes) -> None:
        if not self.saved:
            self.saved.append((key, b"failed"))
            raise LookupError("bug")
        await super().save_snapshot(key, data)


async def test_a_value_whose_save_failed_is_saved_when_remembered_again() -> None:
    storage = _FailingOnceStorage()

    with anyio.fail_after(5):
        async with _local(storage) as local:
            for _ in range(2):
                local.remember(_KEY, "1")
                await wait_all_tasks_blocked()

    assert storage.snapshots == {_KEY: b'"1"'}


class _HeldFailingOnceStorage(MemoryStorage):
    """A Storage whose first save waits for `release`, then raises."""

    def __init__(self) -> None:
        super().__init__()
        self.release = anyio.Event()
        self.failed = False

    async def save_snapshot(self, key: StorageKey, data: bytes) -> None:
        if not self.failed:
            self.failed = True
            await self.release.wait()
            raise LookupError("bug")
        await super().save_snapshot(key, data)


async def test_a_failed_save_keeps_a_newer_value_remembered_meanwhile_and_saves_it() -> None:
    storage = _HeldFailingOnceStorage()

    with anyio.fail_after(5):
        async with _local(storage) as local:
            local.remember(_KEY, "1")
            await wait_all_tasks_blocked()
            local.remember(_KEY, "2")
            storage.release.set()
            await wait_all_tasks_blocked()
            local.remember(_KEY, "2")
            await wait_all_tasks_blocked()

    assert [msgspec.json.decode(data) for _, data in storage.saved] == ["2"]
