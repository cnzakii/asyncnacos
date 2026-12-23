"""StaticServers, a fixed list of servers."""

from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from contextlib import aclosing, asynccontextmanager

import anyio

from ..address import Address

__all__ = ["StaticServers"]


class StaticServers:
    """A fixed list of servers."""

    def __init__(self, addresses: Sequence[str | Address]) -> None:
        """Parse the addresses. Duplicates are removed and the order is kept.

        Args:
            addresses: The servers, as `host[:port]` strings (the default port is 8848) or Address values.

        Raises:
            ValueError: The sequence is empty or a string is not an address.
        """
        parsed = [Address.parse(item) if isinstance(item, str) else item for item in addresses]
        if not parsed:
            raise ValueError("StaticServers needs at least one address")

        self._addresses = tuple(dict.fromkeys(parsed))

    @asynccontextmanager
    async def watch(self) -> AsyncGenerator[AsyncIterator[Sequence[Address]]]:
        """Yield an iterator that returns the list once, then waits until the context exits."""
        async with aclosing(_once(self._addresses)) as servers:
            yield servers

    def __repr__(self) -> str:
        return f"StaticServers({[str(address) for address in self._addresses]})"


async def _once(addresses: Sequence[Address]) -> AsyncGenerator[Sequence[Address]]:
    yield addresses
    await anyio.sleep_forever()
