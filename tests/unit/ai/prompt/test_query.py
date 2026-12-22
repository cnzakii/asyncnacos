from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import partial

import anyio
import pytest
from support.fake_prompt import FakePromptServer
from support.fake_rpc import FakeRpc, Sent
from support.helpers import FAST, unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.ai import Prompt
from asyncnacos.ai.prompt.models import PromptQuery
from asyncnacos.ai.prompt.query import query
from asyncnacos.core.polled import Polled
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import AuthError, NacosError, ServerError, UnavailableError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages import prompt as wire

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_LATEST = PromptQuery(key="translator")
_PROD = PromptQuery(key="translator", label="prod")


@asynccontextmanager
async def _subscriptions(fake: FakeRpc) -> AsyncGenerator[Polled[PromptQuery, Prompt]]:
    with anyio.fail_after(600):
        async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
            subscriptions = Polled(partial(query, rpc, "public"), action="read", backoff=FAST, timeout=1.0)
            task_group.start_soon(each_session, rpc, subscriptions.serve)
            await wait_all_tasks_blocked()
            yield subscriptions
            subscriptions.close()
            task_group.cancel_scope.cancel()


def _served() -> tuple[FakeRpc, FakePromptServer]:
    fake = FakeRpc()
    server = FakePromptServer(fake)
    fake.connect()
    return fake, server


async def test_query_signs_the_prompt_and_returns_none_for_what_does_not_exist() -> None:
    fake, server = _served()
    server.publish("translator", "1.0.0", "Hi")

    async with fake.open(unanswered) as rpc:
        latest = await query(rpc, "public", _LATEST)
        missing = await query(rpc, "public", PromptQuery(key="translator", version="9"))

    assert (latest, missing) == (Prompt(key="translator", version="1.0.0", template="Hi", variables=()), None)
    assert fake.sent[0] == Sent(
        message=wire.QueryPromptRequest(namespace_id="public", prompt_key="translator"),
        resource=Resource(module="ai", namespace="public", group="DEFAULT_GROUP", name="translator"),
        session="session-1",
    )


async def test_query_takes_the_key_and_the_template_that_an_answer_leaves_out() -> None:
    fake = FakeRpc()
    fake.connect()
    answers = [wire.PromptInfo(version="1.0.0"), None]
    fake.answer(wire.QueryPromptRequest, lambda request: wire.QueryPromptResponse(prompt_info=answers.pop(0)))

    async with fake.open(unanswered) as rpc:
        bare = await query(rpc, "public", _LATEST)
        nothing = await query(rpc, "public", _LATEST)

    assert (bare, nothing) == (Prompt(key="translator", version="1.0.0", template="", variables=()), None)


@pytest.mark.parametrize(
    "error", [ServerError("boom", code=500), AuthError("no right", code=403)], ids=["server", "auth"]
)
async def test_query_raises_what_the_server_refuses_it_with(error: NacosError) -> None:
    fake, server = _served()
    server.failures.append(error)

    async with fake.open(unanswered) as rpc:
        with pytest.raises(type(error)) as caught:
            await query(rpc, "public", _LATEST)

    assert caught.value is error


async def test_query_on_a_session_reads_on_that_one_alone() -> None:
    fake, _ = _served()
    ended = fake.session
    fake.connect()

    async with fake.open(unanswered) as rpc:
        with pytest.raises(UnavailableError, match="session-1 ended"):
            await query(rpc, "public", _LATEST, ended)

    assert fake.sent == []


async def test_a_subscription_follows_the_version_that_its_label_names() -> None:
    fake, server = _served()
    seen: list[tuple[str | None, float]] = []

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_PROD) as updates:
        started = anyio.current_time()

        async def read() -> None:
            prompt = await anext(updates)
            seen.append((prompt.version if prompt else None, anyio.current_time() - started))

        await read()
        server.publish("translator", "1.0.0")
        server.label("translator", "prod", "1.0.0")
        await read()
        server.publish("translator", "2.0.0")
        await anyio.sleep(15)
        server.label("translator", "prod", "2.0.0")
        await read()
        del server.versions["translator"]["2.0.0"]
        await read()

    assert seen == [(None, 0.0), ("1.0.0", 10.0), ("2.0.0", 30.0), (None, 40.0)]
