"""Portal, which runs the async client of a blocking client on an event loop in a thread of its own."""

import asyncio
import signal
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Iterator
from concurrent.futures import Future
from contextlib import AbstractAsyncContextManager, AbstractContextManager, ExitStack, contextmanager, suppress
from functools import partial
from types import FrameType, TracebackType
from typing import Any, Generic, ParamSpec, Self, TypeVar

import anyio
import anyio.lowlevel
import msgspec
from anyio.from_thread import BlockingPortal, start_blocking_portal

from asyncnacos.utils.single import SingleEntry

__all__ = ["Portal"]

P = ParamSpec("P")
T = TypeVar("T")

_ExcInfo = tuple[type[BaseException] | None, BaseException | None, TracebackType | None]

# How long the main thread blocks at a time while it waits for the event loop.
_WAIT_SLICE = 0.05


def _result(future: Future[T]) -> T:
    """Return the result of `future`, waking the main thread regularly so that its signal handlers run.

    A signal that another thread receives, or that arrives just before the main thread starts to block, leaves a
    wait without a timeout blocked, and its handler, such as the one of Ctrl+C, unrun until the wait ends.
    """
    if threading.current_thread() is not threading.main_thread():
        return future.result()
    while True:
        try:
            return future.result(timeout=_WAIT_SLICE)
        except TimeoutError:
            # The future may itself have failed with TimeoutError, as an acquisition past its limit does.
            if future.done():
                return future.result()


class _Waits:
    """The waits of the main thread for the event loop, during which Ctrl+C is deferred.

    Python raises KeyboardInterrupt between any two bytecodes, also while the main thread holds the lock of a
    Future that it waits on; the event loop then blocks on that lock for good when it completes the future, and
    the process hangs. While the main thread waits, Ctrl+C instead cancels the innermost wait in the event loop,
    and KeyboardInterrupt is raised once the outermost wait ends, as asyncio.run does; a second Ctrl+C raises it at
    once. Nothing changes in other threads, or while a handler other than Python's own handles SIGINT.
    """

    def __init__(self) -> None:
        self._cancels: list[tuple[asyncio.AbstractEventLoop | None, Callable[[], object] | None]] = []
        self._interrupted = False

    @contextmanager
    def wait(
        self, loop: asyncio.AbstractEventLoop | None = None, cancel: Callable[[], object] | None = None
    ) -> Generator[None]:
        """Defer Ctrl+C while the block waits; `cancel` runs in `loop` on the first one.

        Raises:
            KeyboardInterrupt: Ctrl+C was pressed while the outermost block waited.
        """
        if threading.current_thread() is not threading.main_thread() or (
            not self._cancels and signal.getsignal(signal.SIGINT) is not signal.default_int_handler
        ):
            yield
            return

        if not self._cancels:
            self._interrupted = False
            signal.signal(signal.SIGINT, self._interrupt)
        self._cancels.append((loop, cancel))
        try:
            yield
        finally:
            self._cancels.pop()
            if not self._cancels:
                signal.signal(signal.SIGINT, signal.default_int_handler)
                if self._interrupted:
                    # What the cancellation raised is part of the interrupt, not of its story.
                    raise KeyboardInterrupt from None

    def _interrupt(self, signum: int, frame: FrameType | None) -> None:
        if self._interrupted or not self._cancels:
            raise KeyboardInterrupt
        self._interrupted = True
        loop, cancel = self._cancels[-1]
        if loop is not None and cancel is not None:
            # The loop may have closed; the wait then ends on its own.
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(cancel)


_WAITS = _Waits()


class _Exits:
    """The exits that the contexts open in the event loop wait for, which closing the client gives all at once."""

    def __init__(self) -> None:
        self._waiting: set[anyio.Event] = set()
        self._closed = anyio.Event()

    async def wait(self, left: anyio.Event) -> None:
        """Wait until `left` is set or the client closes, without being cancelled."""
        if self._closed.is_set():
            return

        self._waiting.add(left)
        try:
            # A context may cancel its own block, as a lock does when its lease is lost; a blocking block cannot
            # be interrupted, so the context stays open until that block leaves.
            with anyio.CancelScope(shield=True):
                await left.wait()
        finally:
            self._waiting.discard(left)

    def close(self) -> None:
        """End every wait, present and future."""
        self._closed.set()
        for left in self._waiting:
            left.set()


class _Bridge(AbstractContextManager[T], Generic[T]):
    """An async context manager that one task of the event loop enters and leaves for a blocking `with`."""

    _done: Future[bool | None]
    _left: anyio.Event
    _stepping: anyio.Lock
    _step: anyio.CancelScope

    def __init__(self, opened: "_Open", context: AbstractAsyncContextManager[T], *, name: str) -> None:
        self._portal = opened.portal
        self._exits = opened.exits
        self._loop = opened.loop
        self._context = context
        self._name = name
        self._entered: Future[T] = Future()
        self._leaving: _ExcInfo = (None, None, None)

    def __enter__(self) -> T:
        self._done = self._portal.start_task_soon(self._host)
        try:
            with _WAITS.wait(self._loop, self._done.cancel):
                return _result(self._entered)
        finally:
            # The caller was interrupted, as by KeyboardInterrupt; that stops the entering too.
            if not self._entered.done():
                self._done.cancel()

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> bool | None:
        self._leaving = (exc_type, exc, traceback)
        with _WAITS.wait(self._loop, self._done.cancel):
            # Closing the client ended the wait of the task before stopping the portal, which then refuses the call.
            with suppress(RuntimeError):
                self._portal.call(self._left.set)
            return _result(self._done)

    async def step(self, values: AsyncIterator[Any]) -> Any:
        """Return the next value of `values`, an iterator that the context yielded, in the event loop.

        Raises:
            StopAsyncIteration: `values` ended, or the context left meanwhile.
        """
        async with self._stepping:
            with anyio.CancelScope() as self._step:
                return await anext(values)
        raise StopAsyncIteration

    async def _host(self) -> bool | None:
        left = self._left = anyio.Event()
        self._stepping = anyio.Lock()
        self._step = anyio.CancelScope()
        # Encloses the scopes of the context, so that cancelling it cancels the context as a cancelled block would.
        with anyio.CancelScope() as scope:
            try:
                value = await self._context.__aenter__()
            except anyio.get_cancelled_exc_class():
                # Only closing the client cancels the entering while its caller waits.
                self._entered.set_exception(RuntimeError(f"{self._name} closed"))
                raise
            except BaseException as exc:
                self._entered.set_exception(exc)
                raise
            self._entered.set_result(value)
            await self._exits.wait(left)
            # A step that an interrupted call left running ends first, since an async generator that runs cannot
            # close; the wait is shielded from a cancellation that the context called for its own block.
            self._step.cancel()
            with anyio.CancelScope(shield=True):
                await self._stepping.acquire()
            try:
                return await self._leave(scope)
            finally:
                self._stepping.release()
        return None

    async def _leave(self, scope: anyio.CancelScope) -> bool | None:
        exc = self._leaving[1]
        if exc is None or isinstance(exc, Exception):
            return await self._context.__aexit__(*self._leaving)
        # An interrupt of the blocking block, such as KeyboardInterrupt, would stop the event loop if it were raised
        # in it; the context is cancelled instead, as asyncio.run cancels its main task on Ctrl+C.
        scope.cancel()
        try:
            await anyio.lowlevel.checkpoint()
        except anyio.get_cancelled_exc_class() as cancelled:
            await self._context.__aexit__(type(cancelled), cancelled, cancelled.__traceback__)
            raise


class _Open(msgspec.Struct, frozen=True):
    portal: BlockingPortal
    exits: _Exits
    loop: asyncio.AbstractEventLoop


class Portal:
    """The event loop of a blocking client, in a thread of its own while the client's `with` block runs.

    Entering starts an asyncio event loop in a new thread and enters the async client in it. Leaving leaves the
    client there, which ends the iterations, then ends the contexts that other threads still hold open, cancels
    whatever else runs and joins the thread. An exception of a block reaches the async context it leaves as it
    is; an interrupt, such as KeyboardInterrupt, cancels that context instead and reaches the caller as it is.
    Ctrl+C while the main thread waits for the event loop is deferred; see `_Waits`.
    The methods may be called from several threads at once; called outside the block, or from a thread that runs
    an event loop, they raise RuntimeError. One block may be open at a time; entering again while it is open
    raises RuntimeError.
    """

    def __init__(self, client: AbstractAsyncContextManager[object], *, name: str) -> None:
        """Prepare to run `client`; nothing starts until the portal is entered.

        Args:
            client: The async client.
            name: The name of the blocking client, for the errors.
        """
        self._client = client
        self._name = name
        self._entry = SingleEntry(name)
        self._open: _Open | None = None
        self._stack = ExitStack()

    def __enter__(self) -> Self:
        """Start the event loop thread and enter the client in it; a failure stops the thread again.

        Raises:
            RuntimeError: The portal is open already, or the calling thread runs an event loop.
        """
        _check_thread(self._name)
        with ExitStack() as stack:
            stack.enter_context(self._entry)
            with _WAITS.wait():
                portal = stack.enter_context(start_blocking_portal("asyncio"))
                stack.callback(portal.call, portal.stop, True)
                opened = _Open(portal, portal.call(_Exits), portal.call(asyncio.get_running_loop))
                stack.callback(portal.call, opened.exits.close)
            stack.enter_context(_Bridge(opened, self._client, name=self._name))
            self._open = opened
            stack.callback(setattr, self, "_open", None)
            self._stack = stack.pop_all()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        loop = self._open.loop if self._open is not None else None
        with _WAITS.wait(loop):
            self._stack.__exit__(exc_type, exc, traceback)

    def call(self, func: Callable[P, Awaitable[T]], /, *args: P.args, **kwargs: P.kwargs) -> T:
        """Run a coroutine function in the event loop and return its result."""
        return self._submit(self._opened, partial(func, *args, **kwargs))

    def run(self, func: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> T:
        """Run a plain function in the event loop thread and return its result."""
        return self._submit(self._opened, partial(func, *args, **kwargs))

    def enter(
        self, func: Callable[P, AbstractAsyncContextManager[T]], /, *args: P.args, **kwargs: P.kwargs
    ) -> AbstractContextManager[T]:
        """Make an async context manager in the event loop now, and return a blocking one that holds it open.

        An exception of the blocking block reaches the async context manager as it is, and leaves the blocking
        one unwrapped; an interrupt, such as KeyboardInterrupt, cancels the async context manager instead.
        Entering raises RuntimeError when the client closes before the async context manager is entered.
        """
        return self._bridge(func, *args, **kwargs)

    def iterate(
        self, func: Callable[P, AbstractAsyncContextManager[AsyncIterator[T]]], /, *args: P.args, **kwargs: P.kwargs
    ) -> AbstractContextManager[Iterator[T]]:
        """Like `enter`, for an async context manager that yields an async iterator.

        The blocking context manager yields a plain iterator, each step of which blocks until the async iterator
        yields; it ends when the async iterator ends.
        """
        return self._iterating(self._bridge(func, *args, **kwargs))

    @property
    def _opened(self) -> _Open:
        _check_thread(self._name)
        if self._open is None:
            raise RuntimeError(f"{self._name} works only inside its with block")
        return self._open

    @staticmethod
    def _submit(opened: _Open, func: Callable[[], Any]) -> Any:
        future = opened.portal.start_task_soon(func)
        try:
            with _WAITS.wait(opened.loop, future.cancel):
                return _result(future)
        finally:
            # The caller was interrupted, as by KeyboardInterrupt; that cancels the call too.
            future.cancel()

    def _bridge(
        self, func: Callable[P, AbstractAsyncContextManager[T]], /, *args: P.args, **kwargs: P.kwargs
    ) -> _Bridge[T]:
        opened = self._opened
        return _Bridge(opened, self.run(func, *args, **kwargs), name=self._name)

    @contextmanager
    def _iterating(self, bridge: _Bridge[AsyncIterator[T]]) -> Generator[Iterator[T]]:
        with bridge as values:
            yield self._each(bridge, values)

    def _each(self, bridge: _Bridge[AsyncIterator[T]], values: AsyncIterator[T]) -> Iterator[T]:
        while True:
            try:
                value = self.call(bridge.step, values)
            except StopAsyncIteration:
                return
            yield value


def _check_thread(name: str) -> None:
    try:
        anyio.get_current_task()
    except RuntimeError:
        return
    raise RuntimeError(f"{name} blocks, so it cannot be used in a thread that runs an event loop; use the async client")
