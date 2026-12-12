"""AsyncMachine, a Hypothesis state machine whose rules drive async code, and VirtualLoop, the loop it runs on."""

import asyncio
import logging
from collections.abc import Callable, Coroutine
from typing import Any, TypeVar, TypeVarTuple

import anyio
from hypothesis import settings
from hypothesis.stateful import RuleBasedStateMachine

__all__ = ["STATEFUL", "AsyncMachine", "Refusals", "VirtualLoop", "stall"]

STATEFUL = settings(max_examples=max(400, 4 * settings().max_examples), stateful_step_count=40)
"""The settings of a machine, whose examples are sequences of rules: it takes more of them to search than values.

The 400 of the default profile find what a few rules reach; HYPOTHESIS_PROFILE=long finds what takes more.
"""

T = TypeVar("T")
Ts = TypeVarTuple("Ts")

# More turns of the loop than the tasks ever need between two moves of the clock, as 3001 watches starting at once
# take; a task that spins takes them all, in under a second.
_TURNS = 20_000


class Refusals:
    """The releases that a server refuses, by key, of which a Reconciler gives up those refused for long enough.

    A machine notes each refusal of a release and each answer that took effect; `given_up` then holds the keys
    that the session may keep for good although the client wants nothing of them: the server refused to release
    them from the first refusal until the time that the Reconciler retries a refusal for, less its last delay.

    Attributes:
        given_up: The keys whose release the client may have given up.
    """

    def __init__(self, patience: float) -> None:
        self.given_up: set[Any] = set()
        self._patience = patience
        self._since: dict[Any, float] = {}

    def refused(self, key: object, now: float) -> None:
        """Note that the server refused, at `now`, to release `key`."""
        if now >= self._since.setdefault(key, now) + self._patience:
            self.given_up.add(key)

    def answered(self, key: object) -> None:
        """Note that a request for `key` took effect, which ends its refusals."""
        self._since.pop(key, None)
        self.given_up.discard(key)

    def clear(self) -> None:
        """Forget every refusal, as a new session holds nothing."""
        self._since.clear()
        self.given_up.clear()


class _Jumps:
    """Stands in for the selector of a VirtualLoop: no task can run when the loop asks it to wait."""

    def __init__(self, loop: "VirtualLoop", selector: Any) -> None:
        self._loop = loop
        self._selector = selector

    def select(self, timeout: float | None = None) -> list[Any]:
        loop = self._loop
        loop.turns += 1
        if loop.turns > _TURNS:
            raise AssertionError(f"The tasks ran for {_TURNS} turns of the loop without the clock moving: one spins")
        if timeout == 0:
            return []
        if loop.waiting is not None and not loop.waiting.done():
            loop.waiting.set_result(None)
            return []
        if timeout is None:
            raise AssertionError("Every task waits and no timer is set, so the rule would never end")
        loop.jump(timeout)
        return []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._selector, name)


class VirtualLoop(asyncio.SelectorEventLoop):
    """An event loop without I/O, whose clock stands still while a task can run and then jumps to the next timer.

    So the time that `anyio.current_time` gives is exact and the same on every run, an hour of timers takes no
    time, and `settled` tells when every task waits. A loop whose tasks keep running without ever waiting for the
    clock fails instead of hanging.

    Attributes:
        turns: How many times the loop has turned since the clock last moved, or this was reset.
        waiting: The future of the last `settled` call.
    """

    def __init__(self) -> None:
        self._now = 0.0
        self.turns = 0
        self.waiting: asyncio.Future[None] | None = None
        super().__init__()
        self._selector: Any = _Jumps(self, self._selector)

    def time(self) -> float:
        return self._now

    def settled(self) -> "asyncio.Future[None]":
        """Return a future that is done once no task can run at the current time."""
        self.waiting = self.create_future()
        return self.waiting

    def jump(self, timeout: float) -> None:
        """Move the clock to the next timer, which is `timeout` away unless the loop capped that."""
        # Typed Any to read `_scheduled`, the private heap where asyncio keeps its timers: the time of the next one
        # itself, since adding the difference back may round to just before it.
        loop: Any = self
        self._now = min(loop._scheduled[0].when(), self._now + timeout)
        # The tasks waited for the clock, so they do not spin.
        self.turns = 0

    def stall(self, seconds: float) -> None:
        """Move the clock `seconds` on at once, without running a timer: what a loop blocked that long sees."""
        self._now += seconds


def stall(seconds: float) -> None:
    """Move the clock of the running VirtualLoop `seconds` on without running a timer, as a blocking call would."""
    loop = asyncio.get_running_loop()
    assert isinstance(loop, VirtualLoop), "stall needs a test marked virtual_clock"
    loop.stall(seconds)


class _Errors(logging.Handler):
    """Collects what asyncnacos logs as an error: an exception that is no failure of a server, so a bug."""

    def __init__(self) -> None:
        super().__init__(logging.ERROR)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(self.format(record))


class AsyncMachine(RuleBasedStateMachine):
    """A state machine whose rules run coroutines on a VirtualLoop of its own, one per example.

    Hypothesis calls rules as plain functions, so each rule hands a coroutine to `run`, which runs it and then
    every task until none can run: a rule sees the system at rest and the next rule starts from there. What must
    outlive a rule, such as a client or a block that a later rule leaves, runs in a task that `spawn` starts.
    Time passes only in `advance`, on the clock of the loop, so each example is exact and repeatable.

    An example fails when a spawned task raises, when asyncnacos logs an error, which it does for an exception
    that is no failure of a server, when the loop reports an exception that nothing retrieved, when a rule calls
    `problem`, and when the tasks spin without waiting for the clock.
    """

    def __init__(self) -> None:
        super().__init__()
        self.loop = VirtualLoop()
        self._problems: list[str] = []
        self._errors = _Errors()
        self._broken = False
        logging.getLogger("asyncnacos").addHandler(self._errors)
        self.loop.set_exception_handler(lambda loop, context: self._problems.append(f"Unretrieved: {context}"))
        self._ready: asyncio.Future[None] = self.loop.create_future()
        self._host = self.loop.create_task(self._nursery())
        self.loop.run_until_complete(self._ready)

    @property
    def now(self) -> float:
        """The time on the clock of the loop, which starts at zero."""
        return self.loop.time()

    def run(self, action: Coroutine[Any, Any, T]) -> T:
        """Run `action` on the loop, then every task until none can run, and return what `action` returned."""
        self.loop.turns = 0
        driver = self.loop.create_task(self._settle(action))
        try:
            result = self.loop.run_until_complete(driver)
            self.check()
        except BaseException:
            self._broken = True
            driver.cancel()
            raise
        return result

    def advance(self, seconds: float) -> None:
        """Let `seconds` pass on the clock of the loop, running every timer that comes due."""
        self.run(anyio.sleep(seconds))

    def spawn(self, function: Callable[[*Ts], Coroutine[Any, Any, object]], *args: *Ts) -> None:
        """Start `function(*args)` in a task that lasts until it returns or the example ends; call it in a rule."""
        self._tasks.start_soon(function, *args)

    def problem(self, message: str) -> None:
        """Fail the example at the end of the current rule, from code that must not raise where it is."""
        self._problems.append(message)

    def check(self) -> None:
        """Raise what failed the example so far, if anything."""
        error = self._host.exception() if self._host.done() else None
        if error is not None:
            while isinstance(error, BaseExceptionGroup) and len(error.exceptions) == 1:
                error = error.exceptions[0]
            raise AssertionError("A task of the example failed") from error
        assert not self._errors.messages, "asyncnacos logged an error:\n" + "\n".join(self._errors.messages)
        assert not self._problems, "\n".join(self._problems)

    def teardown(self) -> None:
        logging.getLogger("asyncnacos").removeHandler(self._errors)
        try:
            self.loop.turns = 0
            self.loop.run_until_complete(self._stop())
            # Stopping cancels every task at once, as the end of a program does, which none may fail on.
            self.check()
        except BaseException:
            # A loop that already failed the example may fail again while stopping, which must not hide why.
            if not self._broken:
                raise
        finally:
            self.loop.close()

    async def _nursery(self) -> None:
        async with anyio.create_task_group() as self._tasks:
            self._ready.set_result(None)
            await anyio.sleep_forever()

    async def _settle(self, action: Coroutine[Any, Any, T]) -> T:
        result = await action
        await self.loop.settled()
        return result

    async def _stop(self) -> None:
        self._tasks.cancel_scope.cancel()
        await asyncio.wait([self._host])
        await self.loop.shutdown_asyncgens()
