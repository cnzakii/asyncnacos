import anyio
import pytest
from support.tasks import wait_all_tasks_blocked

from asyncnacos.utils.latest import Derived, Latest

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]


async def test_reader_starts_with_current_value_and_skips_values_it_missed() -> None:
    latest = Latest(1)
    reader = aiter(latest)

    first = await anext(reader)
    latest.publish(2)
    latest.publish(3)
    second = await anext(reader)

    assert (first, second) == (1, 3)


async def test_close_ends_iteration_after_last_unread_value() -> None:
    latest = Latest("a")
    seen: list[str] = []

    async def read() -> None:
        seen.extend([value async for value in latest])

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(read)
        await wait_all_tasks_blocked()
        latest.publish("b")
        latest.close()

    assert seen == ["a", "b"]


async def test_publish_after_close_is_ignored() -> None:
    latest = Latest(0)
    latest.close()

    latest.publish(1)

    assert [value async for value in latest] == [0]


async def test_a_cancelled_wait_reads_nothing_and_the_reader_goes_on() -> None:
    latest = Latest(0)
    reader = aiter(latest)
    first = await anext(reader)

    with anyio.move_on_after(0.01) as waiting:
        await anext(reader)
    latest.publish(1)

    assert (first, waiting.cancelled_caught, await anext(reader)) == (0, True, 1)


async def test_close_with_an_error_raises_it_after_the_last_value() -> None:
    latest = Latest(0)
    reader = aiter(latest)
    error = LookupError("gone")

    latest.publish(1)
    latest.close(error)

    assert await anext(reader) == 1
    with pytest.raises(LookupError) as caught:
        await anext(reader)
    assert caught.value is error


async def test_derived_returns_what_the_step_makes_of_each_value_one_at_a_time() -> None:
    latest = Latest(1)
    derived = Derived(aiter(latest), lambda value: [value] * value)

    latest.publish(0)
    latest.publish(2)
    latest.close()

    assert [value async for value in derived] == [2, 2]


async def test_derived_loses_no_value_to_a_cancelled_wait() -> None:
    latest = Latest(1)
    derived = Derived(aiter(latest), lambda value: [value, -value])
    read = [await anext(derived), await anext(derived)]

    with anyio.move_on_after(0.01) as waiting:
        await anext(derived)
    latest.publish(2)
    latest.close()

    assert (read, waiting.cancelled_caught, [value async for value in derived]) == ([1, -1], True, [2, -2])
