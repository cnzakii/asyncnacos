"""background, a task that runs for as long as a block does."""

from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import asynccontextmanager
from typing import Any, TypeVarTuple

import anyio
import anyio.lowlevel

__all__ = ["background"]

Ts = TypeVarTuple("Ts")


@asynccontextmanager
async def background(function: Callable[[*Ts], Coroutine[Any, Any, object]], *args: *Ts) -> AsyncGenerator[None]:
    """Run `function(*args)` in a task of its own while the block runs, and cancel it when the block exits.

    The task may return early; the block then goes on. The task must handle its own failures. If it raises, the
    block is cancelled and the `async with` raises RuntimeError from that failure. The same happens if it ends by a
    cancellation that neither the exit of the block nor a scope around it caused.

    Otherwise an exception of the block, such as a KeyboardInterrupt, reaches the caller as raised, never wrapped in
    an ExceptionGroup.

    Args:
        function: The async function to run.
        args: Its positional arguments.

    Raises:
        RuntimeError: The task failed.
    """
    name = ".".join(filter(None, (getattr(function, "__module__", None), getattr(function, "__qualname__", None))))
    failures: list[BaseException] = []
    error: BaseException | None = None
    async with anyio.create_task_group() as task_group:
        task_group.start_soon(_guard, function, args, failures, task_group.cancel_scope, name=name)
        try:
            yield
        except anyio.get_cancelled_exc_class():
            raise
        except BaseException as exc:
            error = exc
        finally:
            task_group.cancel_scope.cancel()
    if failures:
        raise RuntimeError(f"The background task {name} failed") from failures[0]
    if error is not None:
        raise error


async def _guard(
    function: Callable[..., Coroutine[Any, Any, object]],
    args: tuple[object, ...],
    failures: list[BaseException],
    scope: anyio.CancelScope,
) -> None:
    try:
        await function(*args)
    except anyio.get_cancelled_exc_class() as exc:
        # Raises the cancellation again if a cancel scope of the task called for it; a cancellation that no scope
        # called for, such as one that a library turned into a bare CancelledError, is a failure of the task.
        await anyio.lowlevel.checkpoint_if_cancelled()
        failures.append(exc)
        scope.cancel()
    except Exception as exc:
        failures.append(exc)
        scope.cancel()
