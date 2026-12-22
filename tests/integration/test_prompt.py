import uuid

import anyio
import pytest
from support.nacos_server import NacosServer, PromptAdmin

from asyncnacos.ai import Prompt, PromptClient, PromptVariable
from asyncnacos.auth import PasswordAuth
from asyncnacos.exceptions import ServerError

pytestmark = [pytest.mark.nacos, pytest.mark.anyio]

_NO_HANDLER = 302


@pytest.fixture
def key(nacos_server: NacosServer) -> str:
    """The key of a prompt no other test uses, on a server that has the Prompt registry."""
    if nacos_server.release < (3, 2):
        pytest.skip("the Prompt registry needs Nacos 3.2")
    return f"asyncnacos-{uuid.uuid4().hex[:12]}"


def _client(server: NacosServer, credentials: PasswordAuth | None) -> PromptClient:
    return PromptClient(servers=[str(server.address)], auth=credentials, timeout=10)


async def test_a_prompt_is_read_by_its_latest_version_a_version_or_a_label(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    admin = PromptAdmin(nacos_server)

    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as prompts:
            before = await prompts.get(key)
            admin.publish(
                key,
                "1.0.0",
                "{{text}} in {{lang}}",
                [{"name": "text", "description": "what"}, {"name": "lang", "defaultValue": "en"}],
            )
            admin.publish(key, "1.0.1", "Hi")
            admin.label(key, "prod", "1.0.0")
            latest = await prompts.get(key)
            exact = await prompts.get(key, version="1.0.0")
            labelled = await prompts.get(key, label="prod")
            no_label = await prompts.get(key, label="nope")
            no_version = await prompts.get(key, version="9.9.9")
            admin.offline(key, "1.0.0")
            offline = (await prompts.get(key, version="1.0.0"), await prompts.get(key, label="prod"))

    assert exact == Prompt(
        key=key,
        version="1.0.0",
        template="{{text}} in {{lang}}",
        variables=(
            PromptVariable(name="text", default=None, description="what"),
            PromptVariable(name="lang", default="en", description=""),
        ),
    )
    assert latest == Prompt(key=key, version="1.0.1", template="Hi", variables=())
    assert (before, labelled, no_label, no_version, offline) == (None, exact, latest, None, (None, None))


async def test_a_subscription_follows_a_label_that_moves(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    admin = PromptAdmin(nacos_server)

    with anyio.fail_after(40):
        async with _client(nacos_server, credentials) as prompts, prompts.subscribe(key, label="prod") as updates:
            first = await anext(updates)
            admin.publish(key, "1.0.0", "one")
            admin.publish(key, "1.0.1", "two")
            admin.label(key, "prod", "1.0.0")
            # The next read of the subscription comes ten seconds after the first.
            second = await anext(updates)
            admin.label(key, "prod", "1.0.1")
            third = await anext(updates)

    assert first is None
    assert [(each.version, each.template) for each in (second, third) if each] == [("1.0.0", "one"), ("1.0.1", "two")]


async def test_a_server_before_3_2_refuses_each_read(
    nacos_server: NacosServer, credentials: PasswordAuth | None
) -> None:
    if nacos_server.release >= (3, 2):
        pytest.skip("needs a server before Nacos 3.2")

    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as prompts:
            healthy = await prompts.is_healthy()
            with pytest.raises(ServerError) as got:
                await prompts.get("asyncnacos-unsupported")
            with pytest.raises(ServerError) as followed:
                async with prompts.subscribe("asyncnacos-unsupported"):
                    raise AssertionError

    assert (healthy, got.value.code, followed.value.code) == (True, _NO_HANDLER, _NO_HANDLER)
