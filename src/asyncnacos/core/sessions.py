"""each_session, which runs the work that follows a connection once per session."""

from collections.abc import Callable, Coroutine
from contextlib import aclosing
from typing import Any

import anyio

from asyncnacos.transport.rpc import Rpc, Session

__all__ = ["each_session"]


async def each_session(rpc: Rpc, work: Callable[[Session], Coroutine[Any, Any, object]]) -> None:
    """Run `work(session)` for each session of `rpc` in turn, until the transport closes.

    The work of a session is cancelled as soon as the session closes, and the next session starts only after it
    has stopped, so the work of two sessions never overlaps. The work handles its own failures; it may return
    early, which leaves the rest of its session idle.

    Args:
        rpc: The transport whose sessions to follow.
        work: What to do on one session, such as replaying what the client holds on the server.
    """
    async with aclosing(rpc.sessions()) as sessions:
        async for session in sessions:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(work, session)
                await session.wait_closed()
                task_group.cancel_scope.cancel()
