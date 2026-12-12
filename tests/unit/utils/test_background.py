import anyio
import pytest

from asyncnacos.utils.background import background

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]


async def test_the_task_runs_during_the_block_and_is_cancelled_at_exit():
    started = anyio.Event()
    cancelled = anyio.Event()

    async def work() -> None:
        started.set()
        try:
            await anyio.sleep_forever()
        finally:
            cancelled.set()

    with anyio.fail_after(5):
        async with background(work):
            await started.wait()
            running = not cancelled.is_set()

    assert running
    assert cancelled.is_set()


@pytest.mark.parametrize("error", [LookupError("boom"), KeyboardInterrupt()], ids=["exception", "interrupt"])
async def test_an_exception_of_the_block_is_raised_unwrapped(error: BaseException):
    with anyio.fail_after(5), pytest.raises(type(error)) as caught:
        async with background(anyio.sleep_forever):
            raise error

    assert caught.value is error


async def test_a_task_that_returns_early_leaves_the_block_running():
    async def finish() -> None:
        pass

    with anyio.fail_after(5):
        async with background(finish):
            await anyio.sleep(0.01)
            finished = True

    assert finished


async def _fail() -> None:
    raise LookupError("bug")


async def _cancelled_by_no_scope() -> None:
    # What grpc.aio raises in place of the cancellation of a scope inside the task.
    raise anyio.get_cancelled_exc_class()()


@pytest.mark.parametrize(
    ("task", "cause"),
    [pytest.param(_fail, LookupError, id="exception"), pytest.param(_cancelled_by_no_scope, BaseException, id="stray")],
)
async def test_a_failed_task_cancels_the_block_and_raises_runtime_error(task, cause):
    with (
        anyio.fail_after(5),
        pytest.raises(RuntimeError, match=f"The background task .*{task.__name__} failed") as caught,
    ):
        async with background(task):
            await anyio.sleep_forever()

    assert isinstance(caught.value.__cause__, cause)


async def test_a_cancellation_around_the_block_is_not_a_failure_of_the_task():
    started = anyio.Event()

    async def work() -> None:
        started.set()
        await anyio.sleep_forever()

    with anyio.fail_after(5), anyio.CancelScope() as scope:
        async with background(work):
            await started.wait()
            scope.cancel()
            await anyio.sleep_forever()

    assert scope.cancelled_caught
