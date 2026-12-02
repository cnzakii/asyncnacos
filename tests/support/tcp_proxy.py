"""TcpProxy: a loopback TCP forwarder that a test cuts and restores, as a network that fails and recovers."""

from contextlib import AsyncExitStack
from typing import Self

import anyio
from anyio.abc import ByteStream, SocketAttribute, SocketStream

__all__ = ["TcpProxy"]


class TcpProxy:
    """Forwards each connection to a loopback port on to a target while entered.

    `cut` closes every forwarded connection, both ways, and makes the proxy close each new one at once, as an
    unreachable server; `restore` forwards new connections again.

    Attributes:
        port: The loopback port the proxy listens on, once entered.
    """

    def __init__(self, target_host: str, target_port: int) -> None:
        self.port = 0
        self._target = (target_host, target_port)
        self._open = True
        self._scopes: set[anyio.CancelScope] = set()
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        async with AsyncExitStack() as stack:
            listener = await stack.enter_async_context(await anyio.create_tcp_listener(local_host="127.0.0.1"))
            self.port = listener.extra(SocketAttribute.local_port)
            task_group = await stack.enter_async_context(anyio.create_task_group())
            stack.callback(task_group.cancel_scope.cancel)
            task_group.start_soon(listener.serve, self._forward)
            self._stack = stack.pop_all()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self._stack.aclose()

    def cut(self) -> None:
        """Close every forwarded connection and refuse new ones."""
        self._open = False
        for scope in self._scopes:
            scope.cancel()

    def restore(self) -> None:
        """Forward new connections again."""
        self._open = True

    async def _forward(self, client: SocketStream) -> None:
        async with client:
            if not self._open:
                return
            with anyio.CancelScope() as scope:
                self._scopes.add(scope)
                try:
                    async with await anyio.connect_tcp(*self._target) as server, anyio.create_task_group() as pumps:
                        pumps.start_soon(_pump, client, server, pumps.cancel_scope)
                        pumps.start_soon(_pump, server, client, pumps.cancel_scope)
                except OSError:
                    pass
                finally:
                    self._scopes.discard(scope)


async def _pump(source: ByteStream, target: ByteStream, scope: anyio.CancelScope) -> None:
    try:
        async for data in source:
            await target.send(data)
    except (anyio.BrokenResourceError, anyio.ClosedResourceError):
        pass
    scope.cancel()
