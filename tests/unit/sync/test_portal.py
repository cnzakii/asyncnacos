import asyncio
import threading
from collections.abc import AsyncGenerator, AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from types import TracebackType

import anyio
import pytest

from asyncnacos.sync.portal import Portal
from asyncnacos.utils.latest import Latest


class _Client:
    """An async client that records where it ran, and whose watches end when it closes."""

    def __init__(self) -> None:
        self.thread: threading.Thread | None = None
        self.left: BaseException | None = None
        self._values: Latest[int] | None = None
        self._arrived: list[int] = []
        self._gathered: anyio.Event | None = None

    async def __aenter__(self) -> "_Client":
        self.thread = threading.current_thread()
        self._values = Latest(0)
        self._gathered = anyio.Event()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.left = exc
        assert self._values is not None
        self._values.close()

    async def echo(self, value: int) -> int:
        return value

    async def gather(self, value: int, *, count: int) -> int:
        """Return `value` once `count` calls are running at once."""
        assert self._gathered is not None
        self._arrived.append(value)
        if len(self._arrived) == count:
            self._gathered.set()
        with anyio.fail_after(5):
            await self._gathered.wait()
        return value

    @asynccontextmanager
    async def watch(self) -> AsyncGenerator[AsyncIterator[int]]:
        assert self._values is not None
        yield aiter(self._values)

    @asynccontextmanager
    async def stuck(self, entering: threading.Event) -> AsyncGenerator[None]:
        """Never finish entering; set `entering` once started."""
        entering.set()
        await anyio.sleep_forever()
        yield


def test_leaving_stops_the_event_loop_thread_after_leaving_the_client_in_it() -> None:
    client = _Client()
    before = set(threading.enumerate())

    with Portal(client, name="Test"):
        during = set(threading.enumerate()) - before
    after = set(threading.enumerate()) - before

    assert (during, after, client.left) == ({client.thread}, set(), None)


def test_an_exception_of_the_block_reaches_the_client_and_the_caller_unwrapped() -> None:
    client = _Client()
    error = LookupError("mine")

    with pytest.raises(LookupError, match="mine") as caught, Portal(client, name="Test"):
        raise error

    assert (caught.value, client.left) == (error, error)


def test_a_failed_entry_raises_unwrapped_and_stops_the_thread() -> None:
    class Refusing(_Client):
        async def __aenter__(self) -> "_Client":
            raise LookupError("refused")

    before = set(threading.enumerate())

    with pytest.raises(LookupError, match="refused"), Portal(Refusing(), name="Test"):
        pass

    assert set(threading.enumerate()) == before


def test_a_call_outside_the_block_raises_runtime_error() -> None:
    client = _Client()
    portal = Portal(client, name="Test")
    with pytest.raises(RuntimeError, match="Test works only inside its with block"):
        portal.call(client.echo, 1)
    with portal:
        pass

    with pytest.raises(RuntimeError, match="Test works only inside its with block"):
        portal.iterate(client.watch)


def test_a_call_from_a_thread_that_runs_an_event_loop_raises_runtime_error() -> None:
    client = _Client()

    async def call(portal: Portal) -> int:
        return portal.call(client.echo, 1)

    with Portal(client, name="Test") as portal, pytest.raises(RuntimeError, match="thread that runs an event loop"):
        asyncio.run(call(portal))


def test_calls_from_several_threads_run_at_once() -> None:
    client = _Client()

    def call(portal: Portal, value: int) -> int:
        return portal.call(client.gather, value, count=4)

    with Portal(client, name="Test") as portal, ThreadPoolExecutor(4) as executor:
        results = list(executor.map(call, [portal] * 4, range(4)))

    assert results == [0, 1, 2, 3]


def test_an_iteration_in_another_thread_ends_when_the_client_closes() -> None:
    client = _Client()
    started = threading.Event()
    seen: list[int] = []

    def follow(portal: Portal) -> None:
        with portal.iterate(client.watch) as values:
            for value in values:
                seen.append(value)
                started.set()

    with ThreadPoolExecutor(1) as executor:
        with Portal(client, name="Test") as portal:
            following = executor.submit(follow, portal)
            assert started.wait(5)
        following.result(timeout=5)

    assert seen == [0]


def test_leaving_does_not_wait_for_a_context_that_another_thread_still_holds_open() -> None:
    client = _Client()
    entered, released = threading.Event(), threading.Event()

    def hold(portal: Portal) -> bool:
        with portal.iterate(client.watch):
            entered.set()
            return released.wait(5)

    with ThreadPoolExecutor(1) as executor:
        with Portal(client, name="Test") as portal:
            holding = executor.submit(hold, portal)
            assert entered.wait(5)
        released.set()
        released_in_time = holding.result(timeout=10)

    assert released_in_time


def test_a_context_still_entering_when_the_client_closes_raises_runtime_error() -> None:
    client = _Client()
    entering = threading.Event()

    def enter(portal: Portal) -> None:
        with portal.enter(client.stuck, entering):
            pass

    with ThreadPoolExecutor(1) as executor:
        with Portal(client, name="Test") as portal:
            entered = executor.submit(enter, portal)
            assert entering.wait(5)
        with pytest.raises(RuntimeError, match="Test closed"):
            entered.result(timeout=5)


def test_entering_while_open_raises_and_entering_after_leaving_starts_again() -> None:
    client = _Client()
    portal = Portal(client, name="Test")

    with portal:
        with pytest.raises(RuntimeError, match="Test is already open"), portal:
            raise AssertionError
        during = portal.call(client.echo, 1)
    with portal:
        again = portal.call(client.echo, 2)

    assert (during, again) == (1, 2)


def test_an_interrupt_of_a_block_cancels_its_contexts_and_reaches_the_caller_as_it_is() -> None:
    client = _Client()
    interrupt = KeyboardInterrupt()
    before = set(threading.enumerate())

    def interrupted() -> None:
        with Portal(client, name="Test") as portal, portal.iterate(client.watch) as values:
            for _ in values:
                raise interrupt

    with pytest.raises(KeyboardInterrupt) as caught:
        interrupted()

    assert (caught.value, set(threading.enumerate())) == (interrupt, before)
    assert isinstance(client.left, asyncio.CancelledError)
