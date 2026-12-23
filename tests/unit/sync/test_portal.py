import asyncio
import os
import signal
import sys
import threading
import time
from collections.abc import AsyncGenerator, AsyncIterator, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from types import TracebackType

import anyio
import pytest

from asyncnacos.sync.portal import _WAITS, EventLoop, Portal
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

    async def hang_briefly(self, started: threading.Event) -> None:
        """Set `started`, then return after 0.5 seconds."""
        started.set()
        await anyio.sleep(0.5)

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

    async def hang(self, started: threading.Event, cancelled: threading.Event) -> None:
        """Set `started`, then run until cancelled, which sets `cancelled`."""
        try:
            started.set()
            await anyio.sleep_forever()
        finally:
            cancelled.set()

    @asynccontextmanager
    async def stuck(self, entering: threading.Event) -> AsyncGenerator[None]:
        """Never finish entering; set `entering` once started."""
        entering.set()
        await anyio.sleep_forever()
        yield

    @asynccontextmanager
    async def granted_late(self, entering: threading.Event, left: list[BaseException | None]) -> AsyncGenerator[None]:
        """Set `entering`, enter 0.5 seconds later whatever cancels it, and add to `left` what the block ended by."""
        entering.set()
        with anyio.CancelScope(shield=True):
            await anyio.sleep(0.5)
        try:
            yield
        except BaseException as exc:
            left.append(exc)
            raise
        left.append(None)

    @asynccontextmanager
    async def failing(self) -> AsyncGenerator[AsyncIterator[int]]:
        """Yield an iterator whose first step raises RuntimeError."""

        async def values() -> AsyncGenerator[int]:
            raise RuntimeError("mine")
            yield 0

        yield values()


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


def test_an_iteration_whose_body_runs_while_the_client_closes_ends_at_its_next_step() -> None:
    client = _Client()
    got_value, closed = threading.Event(), threading.Event()
    seen: list[int] = []

    def follow(portal: Portal) -> None:
        with portal.iterate(client.watch) as values:
            for value in values:
                seen.append(value)
                got_value.set()
                assert closed.wait(5)

    with ThreadPoolExecutor(1) as executor:
        with Portal(client, name="Test") as portal:
            following = executor.submit(follow, portal)
            assert got_value.wait(5)
        closed.set()
        following.result(timeout=5)

    assert seen == [0]


def test_a_runtime_error_of_an_iteration_reaches_the_caller_while_the_client_is_open() -> None:
    client = _Client()

    with Portal(client, name="Test") as portal, portal.iterate(client.failing) as values:
        with pytest.raises(RuntimeError, match="mine"):
            next(values)
        after = portal.call(client.echo, 1)

    assert after == 1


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


def test_a_context_entered_past_the_closing_of_the_client_leaves_without_waiting_for_its_block() -> None:
    client = _Client()
    entering, closed = threading.Event(), threading.Event()
    left: list[BaseException | None] = []

    def enter(portal: Portal) -> bool:
        with portal.enter(client.granted_late, entering, left):
            return closed.wait(5)

    with ThreadPoolExecutor(1) as executor:
        with Portal(client, name="Test") as portal:
            entered = executor.submit(enter, portal)
            assert entering.wait(5)
        ended = list(left)
        closed.set()

        # The client closed, and the context left, while the block was still running.
        assert (ended, entered.result(timeout=5)) == ([None], True)


def test_an_iteration_ends_when_another_thread_leaves_its_block() -> None:
    client = _Client()
    waiting = threading.Event()

    @asynccontextmanager
    async def silent() -> AsyncGenerator[AsyncIterator[int]]:
        async def values() -> AsyncGenerator[int]:
            waiting.set()
            await anyio.sleep_forever()
            yield 0

        yield values()

    with ThreadPoolExecutor(1) as executor, Portal(client, name="Test") as portal:
        with portal.iterate(silent) as values:
            following = executor.submit(list, values)
            assert waiting.wait(5)
        seen = following.result(timeout=5)
        after = portal.call(client.echo, 1)

    assert (seen, after) == ([], 1)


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


_POSIX_ONLY = pytest.mark.skipif(sys.platform == "win32", reason="Windows cannot send SIGINT to one process")


@pytest.fixture
def python_sigint() -> Iterator[None]:
    """Let Python handle SIGINT, which a process started in the background of a shell ignores."""
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    yield
    signal.signal(signal.SIGINT, previous)


def _interrupt_when(started: threading.Event, *, times: int = 1, to_sender: bool = False) -> threading.Thread:
    """Send SIGINT `times` times, 0.2 seconds apart, once `started` is set.

    The signal goes to the process, or with `to_sender` to the sending thread alone, as when the kernel hands Ctrl+C
    to a thread other than the main one.
    """

    def send() -> None:
        assert started.wait(5)
        for _ in range(times):
            time.sleep(0.2)
            if to_sender:
                signal.pthread_kill(threading.get_ident(), signal.SIGINT)
            else:
                os.kill(os.getpid(), signal.SIGINT)

    thread = threading.Thread(target=send)
    thread.start()
    return thread


@_POSIX_ONLY
@pytest.mark.usefixtures("python_sigint")
def test_ctrl_c_while_a_call_waits_cancels_the_call_and_raises_keyboard_interrupt_once_it_ended() -> None:
    client = _Client()
    started = threading.Event()

    cancelled = threading.Event()

    with Portal(client, name="Test") as portal:
        sender = _interrupt_when(started)
        with pytest.raises(KeyboardInterrupt):
            portal.call(client.hang, started, cancelled)
        sender.join()
        after = portal.call(client.echo, 1)

    assert (cancelled.wait(5), after) == (True, 1)
    assert signal.getsignal(signal.SIGINT) is signal.default_int_handler


@_POSIX_ONLY
@pytest.mark.usefixtures("python_sigint")
def test_ctrl_c_that_another_thread_receives_still_interrupts_a_waiting_call() -> None:
    client = _Client()
    started, cancelled = threading.Event(), threading.Event()

    with Portal(client, name="Test") as portal:
        sender = _interrupt_when(started, to_sender=True)
        began = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            portal.call(client.hang, started, cancelled)
        waited = time.monotonic() - began
        sender.join()

    assert (cancelled.wait(5), waited < 5) == (True, True)


@_POSIX_ONLY
@pytest.mark.usefixtures("python_sigint")
def test_ctrl_c_while_an_iteration_waits_cancels_its_context_and_leaves_the_client() -> None:
    client = _Client()
    started = threading.Event()
    before = set(threading.enumerate())

    def watch() -> None:
        with Portal(client, name="Test") as portal, portal.iterate(client.watch) as values:
            for _ in values:
                # The next step waits for a value that never comes.
                started.set()

    sender = _interrupt_when(started)
    with pytest.raises(KeyboardInterrupt):
        watch()
    sender.join()

    assert (isinstance(client.left, asyncio.CancelledError), set(threading.enumerate())) == (True, before)
    assert signal.getsignal(signal.SIGINT) is signal.default_int_handler


@_POSIX_ONLY
@pytest.mark.usefixtures("python_sigint")
def test_ctrl_c_while_a_context_is_entered_past_cancelling_leaves_it_as_an_interrupted_block_does() -> None:
    client = _Client()
    entering = threading.Event()
    left: list[BaseException | None] = []

    with Portal(client, name="Test") as portal:
        sender = _interrupt_when(entering)
        # The context is entered all the same, as a lock that the server grants meanwhile.
        with pytest.raises(KeyboardInterrupt), portal.enter(client.granted_late, entering, left):
            raise AssertionError("the block ran")
        sender.join()
        ended = [type(exc) for exc in left]
        after = portal.call(client.echo, 1)

    # The context has left before KeyboardInterrupt reaches the caller, not when the client closes.
    assert (ended, after) == ([asyncio.CancelledError], 1)
    assert signal.getsignal(signal.SIGINT) is signal.default_int_handler


@_POSIX_ONLY
@pytest.mark.usefixtures("python_sigint")
def test_ctrl_c_while_a_context_is_entering_stops_the_entering() -> None:
    client = _Client()
    entering = threading.Event()

    with Portal(client, name="Test") as portal:
        sender = _interrupt_when(entering)
        with pytest.raises(KeyboardInterrupt), portal.enter(client.stuck, entering):
            raise AssertionError("the block ran")
        sender.join()
        after = portal.call(client.echo, 1)

    assert after == 1


class _SlowToLeave(_Client):
    """A client that takes 3 seconds to leave, whatever cancels it."""

    def __init__(self) -> None:
        super().__init__()
        self.leaving = threading.Event()

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.leaving.set()
        with anyio.CancelScope(shield=True):
            await anyio.sleep(3)


@_POSIX_ONLY
@pytest.mark.usefixtures("python_sigint")
def test_a_second_ctrl_c_raises_at_once_while_the_first_one_waits_for_the_client_to_leave() -> None:
    client = _SlowToLeave()
    sender = _interrupt_when(client.leaving, times=2)
    began = time.monotonic()

    with pytest.raises(KeyboardInterrupt), Portal(client, name="Test"):
        pass
    waited = time.monotonic() - began
    sender.join()

    assert waited < 2
    assert signal.getsignal(signal.SIGINT) is signal.default_int_handler


@_POSIX_ONLY
@pytest.mark.usefixtures("python_sigint")
def test_a_sigint_handler_of_the_caller_stays_in_charge() -> None:
    client = _Client()
    started = threading.Event()
    received: list[int] = []
    previous = signal.signal(signal.SIGINT, lambda signum, frame: received.append(signum))

    try:
        with Portal(client, name="Test") as portal:
            sender = _interrupt_when(started)
            # The handler returns, so the call goes on until its shielded part ends.
            portal.call(client.hang_briefly, started)
            sender.join()
        handler = signal.getsignal(signal.SIGINT)
    finally:
        signal.signal(signal.SIGINT, previous)

    assert (received, handler is not signal.default_int_handler) == ([signal.SIGINT], True)


@pytest.mark.usefixtures("python_sigint")
def test_ctrl_c_during_a_wait_without_a_cancellation_is_raised_when_the_wait_ends() -> None:
    waited: list[str] = []

    def wait() -> None:
        with _WAITS.wait():
            signal.raise_signal(signal.SIGINT)
            waited.append("after the signal")

    with pytest.raises(KeyboardInterrupt):
        wait()

    assert (waited, signal.getsignal(signal.SIGINT) is signal.default_int_handler) == (["after the signal"], True)


def test_a_call_that_the_closing_client_cuts_in_another_thread_raises_runtime_error() -> None:
    client = _Client()
    started, cancelled = threading.Event(), threading.Event()

    with ThreadPoolExecutor(1) as executor:
        with Portal(client, name="Test") as portal:
            call = executor.submit(portal.call, client.hang, started, cancelled)
            assert started.wait(5)
        with pytest.raises(RuntimeError, match=r"^Test closed$"):
            call.result(timeout=5)

    assert cancelled.is_set()


@pytest.mark.usefixtures("python_sigint")
def test_a_ctrl_c_handler_left_behind_by_an_interrupt_still_defers_the_next_wait() -> None:
    # As after a Ctrl+C between restoring the handler and the end of the last wait.
    signal.signal(signal.SIGINT, _WAITS._interrupt)
    waited: list[str] = []

    def wait() -> None:
        with _WAITS.wait():
            signal.raise_signal(signal.SIGINT)
            waited.append("after the signal")

    with pytest.raises(KeyboardInterrupt):
        wait()

    assert (waited, signal.getsignal(signal.SIGINT) is signal.default_int_handler) == (["after the signal"], True)


def test_a_closed_event_loop_drops_what_another_thread_hands_it() -> None:
    loop = EventLoop()
    loop.close()
    ran: list[int] = []
    raised: list[BaseException] = []

    def hand_over() -> None:
        # As the thread of grpc.aio hands a call's completion to the loop that made it.
        try:
            loop.call_soon_threadsafe(ran.append, 1)
        except BaseException as exc:
            raised.append(exc)

    thread = threading.Thread(target=hand_over)
    thread.start()
    thread.join(5)

    assert (ran, raised) == ([], [])


def test_a_portal_runs_on_an_event_loop_on_windows_alone() -> None:
    with Portal(_Client(), name="Test") as portal:
        loop = portal.call(_running_loop)

    # Only Windows needs it, where grpc hands completions over from a thread of its own.
    assert isinstance(loop, EventLoop) is (sys.platform == "win32")


def test_an_open_event_loop_runs_what_another_thread_hands_it() -> None:
    loop = EventLoop()
    try:
        loop.call_soon_threadsafe(loop.stop)
        loop.run_forever()
    finally:
        loop.close()

    assert not loop.is_running()


async def _running_loop() -> asyncio.AbstractEventLoop:
    return asyncio.get_running_loop()
