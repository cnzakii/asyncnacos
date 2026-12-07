import logging
from contextlib import aclosing
from functools import partial

import anyio
import pytest
from support.memory_storage import MemoryStorage

from asyncnacos.core.failover import Followed, follow_failover
from asyncnacos.core.local import LocalData
from asyncnacos.storage import StorageKey

pytestmark = pytest.mark.anyio


def test_readers_keep_deleted_failover_data_until_the_server_sends_a_value_then_read_the_server() -> None:
    followed: Followed[str | None] = Followed(None, lambda value: None if value is None else value.upper())
    seen: list[str | None] = []

    followed.failover = "local"
    followed.publish()
    seen.append(followed.values.value)
    followed.failover = None
    followed.publish()
    seen.append(followed.values.value)
    followed.take("server")
    seen.append(followed.values.value)

    assert seen == ["LOCAL", "LOCAL", "SERVER"]


def test_the_failover_value_wins_over_the_server_and_a_stand_in_shows_only_until_the_server_sends_one() -> None:
    followed: Followed[str | None] = Followed(None)

    followed.stand_in = "snapshot"
    with_stand_in = followed.shown
    followed.take("server")
    with_server = followed.shown
    followed.failover = "local"

    assert (with_stand_in, with_server, followed.shown) == ("snapshot", "server", "local")


def test_a_value_that_show_failed_on_is_neither_shown_nor_held_and_is_shown_when_taken_again() -> None:
    failures: list[Exception] = []

    def show(value: str) -> str:
        if failures:
            raise failures.pop()
        return value.upper()

    followed: Followed[str] = Followed("initial", show)
    followed.take("old")
    failures.append(RuntimeError("the key store is busy"))
    with pytest.raises(RuntimeError, match="busy"):
        followed.take("new")
    after_failure = (followed.server, followed.values.value)
    # Whoever follows the key sees that it still differs from the server, reads the value and takes it again.
    followed.take("new")

    assert (after_failure, followed.server, followed.values.value) == (("old", "OLD"), "new", "NEW")


def test_failover_data_that_show_failed_on_is_shown_at_the_next_publish() -> None:
    failures = [RuntimeError("the key store is busy")]

    def show(value: str) -> str:
        if failures:
            raise failures.pop()
        return value.upper()

    followed: Followed[str] = Followed("initial", show)
    followed.failover = "local"
    with pytest.raises(RuntimeError, match="busy"):
        followed.publish()
    followed.publish()

    assert followed.values.value == "LOCAL"


class _FailingOnce(MemoryStorage):
    def __init__(self) -> None:
        super().__init__()
        self.failures = 1

    async def load_failover(self, key: StorageKey) -> bytes | None:
        if self.failures:
            self.failures -= 1
            raise OSError("the disk is busy")
        return await super().load_failover(key)


async def test_a_round_that_fails_is_logged_once_and_the_next_round_reads_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    storage = _FailingOnce()
    key = StorageKey(module="config", namespace="", group="g", name="d")
    storage.failover[key] = b"local"
    followed = {"d": Followed[str | None](None)}

    with anyio.fail_after(5), caplog.at_level(logging.INFO, "asyncnacos"):
        async with (
            LocalData[str | None](storage, type=str | None, failover=lambda key, data: data.decode()) as local,
            anyio.create_task_group() as task_group,
        ):
            task_group.start_soon(
                partial(follow_failover, local, followed, lambda name: key, interval=0.01, action="read the data")
            )
            async with aclosing(aiter(followed["d"].values)) as values:
                async for value in values:
                    if value == "local":
                        break
            task_group.cancel_scope.cancel()

    assert [(record.levelname, record.getMessage()) for record in caplog.records] == [
        ("WARNING", "Could not read the data; retrying in 0.0 s: the disk is busy"),
        ("INFO", "Recovered from the failures to read the data"),
    ]
