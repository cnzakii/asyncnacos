"""Latest, a value that readers follow without falling behind, and Derived, which maps its values through a step.

Both can be read as safely as `asyncio.Queue.get`: if a wait is cancelled, as by a timeout around `anext`, it reads
nothing and the reader goes on with the next `anext`. An async generator could not do this, because a cancellation
ends it.
"""

from collections import deque
from collections.abc import AsyncIterator, Callable, Iterable
from typing import Generic, Self, TypeVar

import anyio

__all__ = ["Derived", "Latest"]

T = TypeVar("T")
U = TypeVar("U")


class Latest(Generic[T]):
    """The newest of the values published in the event loop.

    Each ``async for`` starts with the current value and then reads each newer one; a reader that falls
    behind skips the values in between, so memory stays bounded whatever the reader's pace. ``close``
    ends every iteration after its last value. Publish and close from the event loop only.
    """

    def __init__(self, value: T) -> None:
        self._value = value
        self._version = 0
        self._closed = False
        self._error: Exception | None = None
        self._changed = anyio.Event()

    @property
    def value(self) -> T:
        """The current value."""
        return self._value

    def publish(self, value: T) -> None:
        """Make value the current one; ignored once closed."""
        if self._closed:
            return

        self._value = value
        self._version += 1
        changed, self._changed = self._changed, anyio.Event()
        changed.set()

    def close(self, error: Exception | None = None) -> None:
        """End every iteration once it has read the current value, by raising `error` if it is given."""
        if not self._closed:
            self._closed, self._error = True, error
        self._changed.set()

    def __aiter__(self) -> "_Reader[T]":
        return _Reader(self)


class _Reader(Generic[T]):
    """One iteration of a Latest: the version it read last, which only a read that returns moves."""

    def __init__(self, latest: Latest[T]) -> None:
        self._latest = latest
        self._seen = -1

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> T:
        latest = self._latest
        while self._seen == latest._version and not latest._closed:
            await latest._changed.wait()
        if self._seen == latest._version:
            if latest._error is not None:
                raise latest._error
            raise StopAsyncIteration
        self._seen = latest._version
        return latest._value


class Derived(Generic[T, U]):
    """The values that `step` makes of each value of `source`, read one at a time. A step may make none or several.

    A cancellation loses no value. The only wait is the read of `source`, and nothing waits between that read and
    the return of the first value `step` made of it. `step` may keep state between calls, such as the last value it
    made.
    """

    def __init__(self, source: AsyncIterator[T], step: Callable[[T], Iterable[U]]) -> None:
        self._source = source
        self._step = step
        self._pending: deque[U] = deque()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> U:
        while not self._pending:
            self._pending.extend(self._step(await anext(self._source)))
        return self._pending.popleft()
