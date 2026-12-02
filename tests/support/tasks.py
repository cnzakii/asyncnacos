"""Helpers about the tasks of a test: library_tasks and wait_all_tasks_blocked."""

import asyncio
from typing import Any

import anyio
import anyio.lowlevel

__all__ = ["library_tasks", "wait_all_tasks_blocked"]


def library_tasks() -> list[str]:
    """Return the names of the running tasks that asyncnacos started, sorted.

    AnyIO names a task after the module and qualified name of its function, so the names tell the tasks of the
    client apart from those of the test and of the fake server.
    """
    names = (task.name or "" for task in anyio.get_running_tasks())
    return sorted(name for name in names if name.startswith("asyncnacos."))


async def wait_all_tasks_blocked() -> None:
    """Return once every other task waits on something, as `anyio.wait_all_tasks_blocked` does.

    AnyIO checks again 0.1 seconds after it finds a task that can run; a task woken by a periodic timer can be
    runnable at every such check, which on some machines never ends. This checks again at the next turn of the
    event loop instead, after the runnable tasks ran.
    """
    this = asyncio.current_task()
    while True:
        await anyio.lowlevel.checkpoint()
        # Typed Any to read `_fut_waiter`, the private attribute where asyncio keeps the future a task waits on.
        others: list[Any] = [task for task in asyncio.all_tasks() if task is not this]
        if all(task._fut_waiter is not None and not task._fut_waiter.done() for task in others):
            return
