import anyio
import pytest
from support.tasks import wait_all_tasks_blocked

from asyncnacos.utils.latest import Latest

pytestmark = pytest.mark.anyio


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
