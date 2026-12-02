import anyio
import pytest
from support.fake_rpc import FakeRpc
from support.helpers import unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core.sessions import each_session
from asyncnacos.transport.rpc import Session

pytestmark = pytest.mark.anyio


async def test_the_work_runs_once_per_session_and_is_cancelled_when_its_session_closes() -> None:
    fake = FakeRpc()
    started: list[str] = []
    cancelled: list[str] = []
    running = anyio.Event()

    async def work(session: Session) -> None:
        nonlocal running
        started.append(session.id)
        running.set()
        try:
            await anyio.sleep_forever()
        finally:
            cancelled.append(session.id)

    with anyio.fail_after(5):
        async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
            task_group.start_soon(each_session, rpc, work)
            fake.connect()
            await running.wait()
            running = anyio.Event()
            fake.connect()
            await running.wait()
            during = list(cancelled)
            fake.drop()
            await wait_all_tasks_blocked()
            task_group.cancel_scope.cancel()

    assert (started, during, cancelled) == (["session-1", "session-2"], ["session-1"], ["session-1", "session-2"])


async def test_it_returns_when_the_transport_closes() -> None:
    fake = FakeRpc()

    async def work(session: Session) -> None:
        await anyio.sleep_forever()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group, fake.open(unanswered) as rpc:
            task_group.start_soon(each_session, rpc, work)
            fake.connect()
            await wait_all_tasks_blocked()

    assert fake.session is None
