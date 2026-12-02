"""Latest, a value that readers follow without falling behind."""

from collections.abc import AsyncGenerator
from typing import Generic, TypeVar

import anyio

__all__ = ["Latest"]

T = TypeVar("T")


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

    def close(self) -> None:
        """End every iteration once it has read the current value."""
        self._closed = True
        self._changed.set()

    async def __aiter__(self) -> AsyncGenerator[T]:
        seen = self._version
        yield self._value
        while True:
            while self._version == seen and not self._closed:
                await self._changed.wait()
            if self._version == seen:
                return
            seen = self._version
            yield self._value
