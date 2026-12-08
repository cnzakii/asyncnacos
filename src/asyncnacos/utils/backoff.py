"""Backoff, the policy that spaces reconnection and retry attempts."""

import random
from collections.abc import Iterator

import msgspec

__all__ = ["Backoff"]


class Backoff(msgspec.Struct, frozen=True, kw_only=True):
    """Exponentially growing delays with random jitter.

    Attributes:
        initial: The first delay, in seconds.
        multiplier: The factor between one delay and the next.
        maximum: The longest delay, in seconds.
        jitter: The fraction by which each delay varies at random, in both directions.
    """

    initial: float = 0.1
    multiplier: float = 2.0
    maximum: float = 5.0
    jitter: float = 0.2

    def __post_init__(self) -> None:
        if not 0 < self.initial <= self.maximum:
            raise ValueError("Backoff needs 0 < initial <= maximum")
        # Written so that NaN, which compares false with every number, is refused too.
        if not self.multiplier >= 1:
            raise ValueError("Backoff needs multiplier >= 1")
        if not 0 <= self.jitter < 1:
            raise ValueError("Backoff needs 0 <= jitter < 1")

    def delays(self) -> Iterator[float]:
        """Yield the delays before each attempt after the first, without end."""
        delay = self.initial
        while True:
            yield delay * random.uniform(1 - self.jitter, 1 + self.jitter)
            delay = min(delay * self.multiplier, self.maximum)
