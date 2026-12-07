"""Followed, a key that a client follows on the server and in its failover data, and follow_failover."""

from collections.abc import Awaitable, Callable, Hashable, Iterable, Mapping
from typing import Generic, NoReturn, TypeVar, cast

import anyio

from asyncnacos.storage.base import StorageKey
from asyncnacos.utils.failure import report_failure, report_recovery
from asyncnacos.utils.latest import Latest

from .local import LocalData

__all__ = ["Followed", "close_all", "follow_failover", "server_value"]

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")


class Followed(Generic[V]):
    """One followed key: the value the server sent, the failover value that wins over it, and what readers read.

    Readers read the failover value while there is one, else the server value, else the stand-in, such as a
    snapshot taken while no server answered; each value they read has gone through `show`. While none of them
    is known they read nothing new, so deleting the failover data before the server sent a value leaves them on
    the failover value until it does.

    Attributes:
        failover: The value of the failover data, or None while there is none.
        stand_in: What readers read while neither the failover data nor the server gives a value, or None.
        values: What readers read, starting with the initial value.
    """

    def __init__(self, initial: V, show: Callable[[V], V] | None = None) -> None:
        """Follow a key of which readers know nothing but `initial` yet.

        Args:
            initial: What readers read first.
            show: Turns each value into what readers read, once per value; None hands them the value as it is.
        """
        self.failover: V | None = None
        self.stand_in: V | None = None
        self.values: Latest[V] = Latest(initial)
        self._show = show
        self._server: tuple[V] | tuple[()] = ()
        self._shown: tuple[V] | tuple[()] = (initial,)

    @property
    def known(self) -> bool:
        """Whether the server sent a value."""
        return bool(self._server)

    @property
    def server(self) -> V | None:
        """The newest value the server sent, or None while it sent none."""
        return self._server[0] if self._server else None

    @property
    def shown(self) -> V | None:
        """What readers read now, before `show`, or None while none of the values is known."""
        current = self._current()
        return current[0] if current else None

    def take(self, value: V) -> None:
        """Hold `value` as the value the server sent, and hand the readers what they read now.

        Raises:
            Exception: Whatever `show` raised; `value` is then not held, so that the key still differs from the
                server and is read from it again.
        """
        held = self._server
        self._server = (value,)
        try:
            self.publish()
        except BaseException:
            self._server = held
            raise

    def publish(self) -> None:
        """Hand the readers what they read now, when it changed.

        Raises:
            Exception: Whatever `show` raised; the readers then stay on what they read, and the next call shows
                the value again.
        """
        current = self._current()
        if current and current != self._shown:
            self.values.publish(current[0] if self._show is None else self._show(current[0]))
            self._shown = current

    def _current(self) -> tuple[V] | tuple[()]:
        if self.failover is not None:
            return (self.failover,)
        if self._server:
            return self._server
        return () if self.stand_in is None else (self.stand_in,)


async def server_value(followed: Followed[V], settled: Callable[[], Awaitable[None]]) -> V:
    """Return the value that the server sent of a followed key once `settled` returns, which a sync then took.

    Raises:
        Exception: Whatever `settled` raised; see `EntryLifecycle.open`.
    """
    await settled()
    return cast(V, followed.server)


async def follow_failover(
    local: LocalData[V],
    followed: Mapping[K, Followed[V]],
    local_key: Callable[[K], StorageKey],
    *,
    interval: float,
    action: str,
) -> NoReturn:
    """Read the failover data of every followed key every `interval` seconds, until cancelled.

    A key whose data cannot be read, or whose value cannot be shown, is reported by the shared policy with the
    key and read again in the next round; the other keys are read all the same.

    Args:
        local: Where the failover data is read.
        followed: The followed keys, read anew each round.
        local_key: The key that the local copies of a followed key are kept under.
        interval: Seconds between rounds.
        action: What reading one key does, for the log, completing "Could not ...".
    """
    while True:
        await anyio.sleep(interval)
        recovered = True
        for key, each in list(followed.items()):
            try:
                each.failover = await local.failover(local_key(key))
                each.publish()
            except Exception as exc:
                recovered = False
                report_failure(exc, f"{action} for {key!r}", interval)
        if recovered:
            report_recovery()


def close_all(followed: Iterable[Followed[V]]) -> None:
    """End the reading of every followed key, as the client closes."""
    for each in followed:
        each.values.close()
