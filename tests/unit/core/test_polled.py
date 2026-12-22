from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import anyio
import pytest
from support.fake_rpc import FakeRpc
from support.helpers import FAST, unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core.polled import Polled
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import AuthError, NacosError, ServerError, UnavailableError, UnsupportedError
from asyncnacos.transport.rpc import Session

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]


class _Source:
    """The values that a Polled reads, and the reads made of them.

    Attributes:
        values: The value of each key that exists.
        failures: The errors that the next reads raise, in order.
        reads: The key and the id of the session of each read.
    """

    def __init__(self, **values: str) -> None:
        self.values = values
        self.failures: list[NacosError] = []
        self.reads: list[tuple[str, str]] = []

    async def read(self, key: str, session: Session) -> str | None:
        self.reads.append((key, session.id))
        if self.failures:
            raise self.failures.pop(0)
        return self.values.get(key)


@asynccontextmanager
async def _polled(source: _Source, fake: FakeRpc | None = None) -> AsyncGenerator[Polled[str, str]]:
    """A Polled of `source` served on the sessions of `fake`, by default one that is connected."""
    if fake is None:
        fake = FakeRpc()
        fake.connect()
    with anyio.fail_after(600):
        async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
            polled = Polled(source.read, action="read", backoff=FAST, timeout=1.0)
            task_group.start_soon(each_session, rpc, polled.serve)
            await wait_all_tasks_blocked()
            yield polled
            polled.close()
            task_group.cancel_scope.cancel()


async def test_a_subscription_yields_each_value_that_differs_read_every_ten_seconds() -> None:
    source = _Source()
    seen: list[tuple[str | None, float]] = []

    async with _polled(source) as polled, polled.subscribe("k") as values:
        started = anyio.current_time()

        async def read() -> None:
            value = await anext(values)
            seen.append((value, anyio.current_time() - started))

        await read()
        source.values["k"] = "a"
        await read()
        await anyio.sleep(15)
        source.values["k"] = "b"
        await read()
        del source.values["k"]
        await read()

    assert seen == [(None, 0.0), ("a", 10.0), ("b", 30.0), (None, 40.0)]


async def test_subscriptions_of_one_key_share_their_reads_until_the_last_one_ends() -> None:
    source = _Source(k="a", other="b")

    async with _polled(source) as polled:
        async with polled.subscribe("k") as first, polled.subscribe("k") as second:
            values = [await anext(first), await anext(second)]
            async with polled.subscribe("other") as other:
                values.append(await anext(other))
            during = [key for key, _ in source.reads]
        await anyio.sleep(25)

    assert (values, during, len(source.reads)) == (["a", "a", "b"], ["k", "other"], 2)


async def test_a_new_session_reads_the_followed_keys_at_once() -> None:
    source = _Source(k="a")
    fake = FakeRpc()
    fake.connect()

    async with _polled(source, fake) as polled, polled.subscribe("k") as values:
        await anext(values)
        started = anyio.current_time()
        source.values["k"] = "b"
        fake.connect()
        second = await anext(values)
        waited = anyio.current_time() - started

    assert (second, waited, source.reads) == ("b", 0.0, [("k", "session-1"), ("k", "session-2")])


async def test_a_read_that_fails_is_retried_and_the_subscription_keeps_its_value_meanwhile() -> None:
    source = _Source(k="a")

    async with _polled(source) as polled, polled.subscribe("k") as values:
        started = anyio.current_time()
        await anext(values)
        source.failures.append(UnavailableError("down"))
        await anyio.sleep(15)
        during = len(source.reads)
        source.values["k"] = "b"
        second = await anext(values)
        waited = round(anyio.current_time() - started, 2)

    # The read at ten seconds failed and was retried after the backoff; the next read came ten seconds after it.
    assert (during, second, waited) == (3, "b", 20.01)


@pytest.mark.parametrize(
    "error",
    [ServerError("boom", code=500), AuthError("no right", code=403), UnsupportedError("too old")],
    ids=["server", "auth", "unsupported"],
)
async def test_a_first_read_that_is_refused_raises_on_entering_and_the_next_subscription_starts_afresh(
    error: NacosError,
) -> None:
    source = _Source(k="a")
    source.failures.append(error)

    async with _polled(source) as polled:
        with pytest.raises(type(error)) as caught:
            async with polled.subscribe("k"):
                raise AssertionError
        await anyio.sleep(25)
        before = len(source.reads)
        async with polled.subscribe("k") as values:
            first = await anext(values)

    assert (caught.value, before, first) == (error, 1, "a")


async def test_without_a_session_entering_a_subscription_raises_unavailable_after_the_timeout() -> None:
    source = _Source(k="a")

    async with _polled(source, FakeRpc()) as polled:
        started = anyio.current_time()
        with pytest.raises(UnavailableError, match=r"No server answered within 1\.0 s"):
            async with polled.subscribe("k"):
                raise AssertionError
        waited = anyio.current_time() - started

    assert (waited, source.reads) == (1.0, [])


async def test_a_later_read_that_is_unsupported_ends_the_iteration_with_it_and_the_reads_of_the_key() -> None:
    source = _Source(k="a")

    async with _polled(source) as polled, polled.subscribe("k") as values:
        await anext(values)
        source.failures.append(UnsupportedError("too old"))
        with pytest.raises(UnsupportedError, match="too old"):
            await anext(values)
        await anyio.sleep(25)

    assert len(source.reads) == 2


async def test_close_ends_the_iteration_of_every_subscription() -> None:
    source = _Source(k="a")

    async with _polled(source) as polled, polled.subscribe("k") as values:
        polled.close()
        rest = [value async for value in values]

    assert rest == ["a"]
