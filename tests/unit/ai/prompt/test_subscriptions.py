from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import anyio
import pytest
from support.fake_prompt import FakePromptServer
from support.fake_rpc import FakeRpc, Sent
from support.helpers import FAST, unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.ai import Prompt
from asyncnacos.ai.prompt.models import PromptQuery
from asyncnacos.ai.prompt.subscriptions import Subscriptions, query
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import AuthError, NacosError, ServerError, UnavailableError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages import prompt as wire
from asyncnacos.utils.latest import Latest

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_LATEST = PromptQuery(key="translator")
_PROD = PromptQuery(key="translator", label="prod")


@asynccontextmanager
async def _subscriptions(fake: FakeRpc) -> AsyncGenerator[Subscriptions]:
    with anyio.fail_after(600):
        async with fake.open(unanswered) as rpc, anyio.create_task_group() as task_group:
            subscriptions = Subscriptions(rpc, namespace="public", backoff=FAST, timeout=1.0)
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


async def test_a_subscription_yields_each_value_that_differs_read_every_ten_seconds() -> None:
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


async def test_subscriptions_of_one_query_share_their_reads_and_ending_them_sends_nothing() -> None:
    fake, server = _served()
    server.publish("translator", "1.0.0")

    async with _subscriptions(fake) as subscriptions:
        async with subscriptions.subscribe(_PROD) as first, subscriptions.subscribe(_PROD) as second:
            values = (await anext(first), await anext(second))
            async with subscriptions.subscribe(_LATEST) as latest:
                await anext(latest)
            during = [request.label for request in fake.sent_of(wire.QueryPromptRequest)]
        await anyio.sleep(25)

    assert values[0] is values[1]
    assert (during, len(fake.sent)) == (["prod", None], 2)


async def test_a_new_session_reads_the_followed_prompts_at_once() -> None:
    fake, server = _served()
    server.publish("translator", "1.0.0")

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_LATEST) as updates:
        await anext(updates)
        started = anyio.current_time()
        server.publish("translator", "2.0.0")
        fake.connect()
        second = await anext(updates)
        waited = anyio.current_time() - started

    assert (second and second.version, waited) == ("2.0.0", 0.0)
    assert [item.session for item in fake.sent] == ["session-1", "session-2"]


async def test_a_followed_prompt_is_read_on_the_session_it_is_synced_on_alone() -> None:
    fake, _ = _served()
    ended = fake.session
    assert ended is not None
    fake.connect()

    async with fake.open(unanswered) as rpc:
        subscriptions = Subscriptions(rpc, namespace="public", backoff=FAST, timeout=1.0)
        with pytest.raises(UnavailableError, match="session-1 ended"):
            await subscriptions.sync(ended, _LATEST, Latest(None))

    assert fake.sent == []


async def test_a_read_that_fails_is_retried_and_the_subscription_keeps_its_value_meanwhile() -> None:
    fake, server = _served()
    server.publish("translator", "1.0.0")

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_LATEST) as updates:
        started = anyio.current_time()
        await anext(updates)
        server.failures.append(UnavailableError("down"))
        await fake.requested(wire.QueryPromptRequest, 3, timeout=60)
        server.publish("translator", "2.0.0")
        second = await anext(updates)
        waited = round(anyio.current_time() - started, 2)

    # The read at ten seconds failed and was retried after the backoff; the next read came ten seconds after it.
    assert (second and second.version, waited) == ("2.0.0", 20.01)


async def test_a_subscription_whose_first_read_is_refused_raises_on_entering_and_the_next_starts_afresh() -> None:
    fake, server = _served()
    server.publish("translator", "1.0.0")
    error = ServerError("RequestHandler Not Found", code=302)
    server.failures.append(error)

    async with _subscriptions(fake) as subscriptions:
        with pytest.raises(ServerError) as caught:
            async with subscriptions.subscribe(_LATEST):
                raise AssertionError
        async with subscriptions.subscribe(_LATEST) as updates:
            first = await anext(updates)

    assert (caught.value, first and first.version) == (error, "1.0.0")


async def test_close_ends_the_iteration_of_every_subscription() -> None:
    fake, server = _served()
    server.publish("translator", "1.0.0")

    async with _subscriptions(fake) as subscriptions, subscriptions.subscribe(_LATEST) as updates:
        subscriptions.close()
        rest = [prompt async for prompt in updates]

    assert [prompt and prompt.version for prompt in rest] == ["1.0.0"]
