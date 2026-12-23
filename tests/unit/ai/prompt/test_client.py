from collections.abc import Mapping
from typing import Any

import anyio
import pytest
from support.fake_nacos import PORT_OFFSET, FakeNacos
from support.tasks import library_tasks

from asyncnacos.ai import Prompt, PromptClient, PromptVariable
from asyncnacos.exceptions import ServerError, UnsupportedError
from asyncnacos.protocol import Response
from asyncnacos.protocol.messages import prompt as wire
from asyncnacos.protocol.messages.config import ConfigChangeNotifyRequest

pytestmark = pytest.mark.anyio


def _client(nacos: FakeNacos, **options: Any) -> PromptClient:
    return PromptClient(servers=[str(nacos.address)], grpc_port_offset=PORT_OFFSET, timeout=2.0, **options)


def _found(request: wire.QueryPromptRequest, headers: Mapping[str, str]) -> Response:
    info = wire.PromptInfo(
        prompt_key=request.prompt_key,
        version=request.version or "2.0.0",
        template="{{text}} in {{lang}}",
        variables=[
            wire.PromptVariableInfo(name="text"),
            wire.PromptVariableInfo(name="lang", default_value="", description="language"),
        ],
    )
    return wire.QueryPromptResponse(prompt_info=info)


def _refused(code: int) -> Any:
    return lambda request, headers: wire.QueryPromptResponse(result_code=500, error_code=code, message="refused")


def _queries(nacos: FakeNacos) -> list[Any]:
    return [item.message for item in nacos.received if isinstance(item.message, wire.QueryPromptRequest)]


@pytest.mark.parametrize(
    ("arguments", "match"),
    [
        pytest.param({"timeout": -1}, r"\$\.timeout", id="timeout"),
        pytest.param({"namespace": "a b"}, r"\$\.namespace", id="namespace"),
        pytest.param({"storage": None}, "unknown field `storage`", id="storage"),
    ],
)
def test_the_constructor_validates_its_arguments(arguments: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        PromptClient(servers=["127.0.0.1"], **arguments)


async def test_the_entry_points_validate_their_arguments_before_sending(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _client(nacos) as prompts:
            for arguments, match in (
                ({"key": " "}, r"\$\.key"),
                ({"key": "t", "version": ""}, r"\$\.version"),
                ({"key": "t", "label": " "}, r"\$\.label"),
                ({"key": "t", "version": "1.0.0", "label": "prod"}, "not both"),
            ):
                with pytest.raises(ValueError, match=match):
                    await prompts.get(**arguments)
                with pytest.raises(ValueError, match=match):
                    prompts.subscribe(**arguments)

    assert _queries(nacos) == []


async def test_get_reads_the_latest_a_version_or_a_label(nacos: FakeNacos) -> None:
    nacos.handle(wire.QueryPromptRequest, _found)

    with anyio.fail_after(5):
        async with _client(nacos, namespace="ns") as prompts:
            latest = await prompts.get("translator")
            await prompts.get("translator", version="1.0.0")
            await prompts.get("translator", label="prod")
            connection = await nacos.connected()

    assert latest == Prompt(
        key="translator",
        version="2.0.0",
        template="{{text}} in {{lang}}",
        variables=(
            PromptVariable(name="text", default=None, description=""),
            PromptVariable(name="lang", default="", description="language"),
        ),
    )
    assert (connection.setup.labels or {}).get("module") == "ai"
    assert [(each.namespace_id, each.prompt_key, each.version, each.label) for each in _queries(nacos)] == [
        ("ns", "translator", None, None),
        ("ns", "translator", "1.0.0", None),
        ("ns", "translator", None, "prod"),
    ]


async def test_get_returns_none_for_404_and_raises_other_failures(nacos: FakeNacos) -> None:
    nacos.handle(wire.QueryPromptRequest, _refused(404))

    with anyio.fail_after(5):
        async with _client(nacos) as prompts:
            missing = await prompts.get("translator")
            nacos.handle(wire.QueryPromptRequest, _refused(500))
            with pytest.raises(ServerError, match="refused") as caught:
                await prompts.get("translator")

    assert (missing, caught.value.code) == (None, 500)


async def test_a_server_without_the_registry_raises_unsupported(nacos: FakeNacos) -> None:
    # The fake has no handler for the request, and answers as a server before 3.2.
    with anyio.fail_after(5):
        async with _client(nacos) as prompts:
            with pytest.raises(UnsupportedError):
                await prompts.get("translator")
            with pytest.raises(UnsupportedError):
                async with prompts.subscribe("translator"):
                    raise AssertionError


async def test_leaving_the_client_ends_the_subscriptions_and_closes_the_connection(nacos: FakeNacos) -> None:
    nacos.handle(wire.QueryPromptRequest, _found)

    with anyio.fail_after(5):
        async with _client(nacos) as prompts:
            async with prompts.subscribe("translator") as updates:
                first = await anext(updates)
                await prompts.__aexit__(None, None, None)
                rest = [prompt async for prompt in updates]
            connection = await nacos.connected()
            await connection.closed.wait()
            with pytest.raises(RuntimeError, match="only inside"):
                await prompts.get("translator")

    assert (first and first.version, rest, library_tasks()) == ("2.0.0", [], [])


async def test_the_client_opens_one_block_at_a_time_and_again_after_it(nacos: FakeNacos) -> None:
    nacos.handle(wire.QueryPromptRequest, _found)
    prompts = _client(nacos)

    with anyio.fail_after(5):
        with pytest.raises(RuntimeError, match="only inside"):
            prompts.subscribe("translator")
        async with prompts:
            with pytest.raises(RuntimeError, match="already"):
                async with prompts:
                    raise AssertionError
        async with prompts:
            again = await prompts.get("translator")

    assert (again and again.version, repr(prompts)) == ("2.0.0", "PromptClient(namespace='')")


async def test_health_follows_the_server_and_a_push_of_another_service_is_not_answered(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _client(nacos) as prompts:
            healthy = await prompts.is_healthy()
            connection = await nacos.connected()
            with pytest.raises(TimeoutError):
                await connection.push(ConfigChangeNotifyRequest(), timeout=0.2)

    assert healthy
