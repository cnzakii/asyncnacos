"""Properties of Latest under any interleaving of publishing, reading and closing."""

from typing import Literal

import anyio
from hypothesis import given
from hypothesis import strategies as st
from support.tasks import wait_all_tasks_blocked

from asyncnacos.utils.latest import Latest

_Step = Literal["publish", "settle", "start", "close"]
_SCHEDULES = st.lists(st.sampled_from(["publish", "publish", "settle", "start", "close"]), max_size=40)


@given(_SCHEDULES)
def test_a_reader_sees_the_current_value_first_then_only_newer_ones_and_ends_with_the_last(
    schedule: list[_Step],
) -> None:
    async def run() -> None:
        latest = Latest(0)
        published = [0]  # The values that were current, in order; they only grow.
        closed = False
        readers: list[tuple[int, list[int]]] = []  # The value current at the start, and what the reader saw.
        running: list[list[int]] = []

        async def read(seen: list[int]) -> None:
            async for value in latest:
                seen.append(value)  # noqa: PERF401 - The test reads `seen` while the reader is running.

        async with anyio.create_task_group() as task_group:
            for step in schedule:
                if step == "publish" and not closed:
                    published.append(published[-1] + 1)
                    latest.publish(published[-1])
                elif step == "publish":
                    latest.publish(-1)  # Ignored once closed.
                elif step == "start":
                    seen: list[int] = []
                    readers.append((published[-1], seen))
                    running.append(seen)
                    task_group.start_soon(read, seen)
                    await wait_all_tasks_blocked()
                elif step == "close":
                    closed = True
                    latest.close()
                else:
                    await wait_all_tasks_blocked()
                    if not closed:
                        # A reader that has had its turn holds the newest value.
                        assert all(seen[-1] == published[-1] for seen in running)
            latest.close()

        assert latest.value == published[-1]
        for started_with, seen in readers:
            assert seen[0] == started_with
            assert seen == sorted(set(seen))
            assert set(seen) <= set(published)
            assert seen[-1] == published[-1]

    anyio.run(run)


@given(values=st.lists(st.integers(), max_size=10))
def test_a_reader_started_after_the_close_sees_the_last_value_only(values: list[int]) -> None:
    async def run() -> list[int | None]:
        latest: Latest[int | None] = Latest(None)
        for value in values:
            latest.publish(value)
        latest.close()
        return [value async for value in latest]

    assert anyio.run(run) == [values[-1] if values else None]
