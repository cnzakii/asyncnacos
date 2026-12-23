import uuid
from typing import Any

import anyio
import pytest
from support.nacos_server import NacosServer, read_too_early
from support.tcp_proxy import TcpProxy

from asyncnacos.ai import McpEndpoint, McpRegistryClient, McpServerInfo
from asyncnacos.auth import PasswordAuth
from asyncnacos.exceptions import ConflictError, ServerError, UnsupportedError
from asyncnacos.utils.backoff import Backoff

pytestmark = [pytest.mark.nacos, pytest.mark.anyio]

_TOOL = {
    "name": "add",
    "description": "Adds two numbers",
    "inputSchema": {"type": "object", "properties": {"a": {"type": "integer"}}, "required": ["a"]},
}
_A = McpEndpoint(scheme="http", host="10.2.0.1", port=8001, path="/mcp")
_B = McpEndpoint(scheme="http", host="10.2.0.2", port=8002, path="/mcp")
_FAST = Backoff(initial=0.1, maximum=0.5)


@pytest.fixture
def name(nacos_server: NacosServer) -> str:
    """The name of an MCP server no other test uses, on a server that has the MCP registry."""
    if nacos_server.version == 2:
        pytest.skip("the MCP registry needs Nacos 3")
    return f"asyncnacos-{uuid.uuid4().hex[:12]}"


def _client(server: NacosServer, credentials: PasswordAuth | None, **options: Any) -> McpRegistryClient:
    return McpRegistryClient(servers=[str(server.address)], auth=credentials, timeout=10, **options)


def _through(proxy: TcpProxy, server: NacosServer, credentials: PasswordAuth | None) -> McpRegistryClient:
    """A client whose gRPC connection goes through `proxy`, while its login goes to the server directly."""
    offset = proxy.port - server.address.port
    return McpRegistryClient(
        servers=[str(server.address)], auth=credentials, grpc_port_offset=offset, backoff=_FAST, timeout=10
    )


async def _publish(client: McpRegistryClient, name: str, *, version: str, **definition: Any) -> None:
    """Publish a version and return once the server reads it, which 3.3.1 may fail to for a moment."""
    try:
        await client.publish(name, version=version, **definition)
    except ServerError as exc:
        if not read_too_early(exc):
            raise
    while True:
        try:
            if await client.get(name, version=version) is not None:
                return
        except ServerError as exc:
            if not read_too_early(exc):
                raise
        await anyio.sleep(0.1)


async def _until(client: McpRegistryClient, name: str, *expected: McpEndpoint, version: str = "1.0.0") -> McpServerInfo:
    """Read an MCP server until its endpoints are exactly `expected`."""
    while True:
        info = await client.get(name, version=version)
        assert info is not None
        if info.endpoints == expected:
            return info
        # The server shows a registration at once, and its removal about half a second later.
        await anyio.sleep(0.1)


async def test_a_published_server_is_read_with_its_definition_and_its_tools(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as mcp:
            before = await mcp.get(name)
            await _publish(mcp, name, version="1.0.0", description="A calculator", tools=[{**_TOOL, "title": "Add"}])
            async with _client(nacos_server, credentials) as other:
                latest = await other.get(name)
            exact = await mcp.get(name, version="1.0.0")
            missing = await mcp.get(name, version="9.9.9")
            # Every kind of character that a version may hold.
            await _publish(mcp, name, version="2.0.0-rc.1_a:B", path="/sse", transport="sse")
            second = await mcp.get(name, version="2.0.0-rc.1_a:B")

    # Nacos keeps the fields of a tool that it knows, which the title is not among.
    assert latest == McpServerInfo(
        name=name, version="1.0.0", description="A calculator", transport="streamable-http", tools=(_TOOL,)
    )
    assert (before, exact, missing) == (None, latest, None)
    assert second == McpServerInfo(name=name, version="2.0.0-rc.1_a:B", transport="sse")


async def test_the_latest_version_is_the_first_then_what_the_server_makes_of_latest(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    seen: list[str | None] = []

    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as mcp:
            for version, latest in (("1.0.0", False), ("2.0.0", False), ("3.0.0", True), ("2.5.0", False)):
                await _publish(mcp, name, version=version, latest=latest)
                info = await mcp.get(name)
                seen.append(info.version if info else None)

    if nacos_server.release < (3, 3):
        # Before 3.3 the server answers with the version published last, whatever `latest` says.
        assert seen == ["1.0.0", "2.0.0", "3.0.0", "2.5.0"]
    else:
        assert seen == ["1.0.0", "1.0.0", "3.0.0", "3.0.0"]


async def test_publishing_a_version_that_exists_raises_conflict_and_changes_nothing(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as mcp:
            await _publish(mcp, name, version="1.0.0", description="first")
            with pytest.raises(ConflictError) as caught:
                await mcp.publish(name, version="1.0.0", description="second")
            info = await mcp.get(name, version="1.0.0")

    assert (caught.value.code, info and info.description) == (409, "first")


async def test_a_registered_address_is_read_at_once_and_until_its_block_leaves(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with anyio.fail_after(60):
        async with _client(nacos_server, credentials) as observer, _client(nacos_server, credentials) as owner:
            await _publish(owner, name, version="1.0.0")
            async with owner.register(name, _A.host, _A.port, version="1.0.0"):
                at_once = await observer.get(name, version="1.0.0")
                with pytest.raises(RuntimeError, match="has an open register block already"):
                    async with owner.register(name, _B.host, _B.port, version="1.0.0"):
                        raise AssertionError
                # Another connection adds its address to the version.
                async with observer.register(name, _B.host, _B.port, version="1.0.0"):
                    both = await _until(observer, name, _A, _B)
                await _until(observer, name, _A)
            await _until(observer, name)

    assert at_once is not None
    assert (at_once.endpoints, [each.url for each in both.endpoints]) == (
        (_A,),
        ["http://10.2.0.1:8001/mcp", "http://10.2.0.2:8002/mcp"],
    )


async def test_the_addresses_of_the_versions_of_a_server_are_kept_apart(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with anyio.fail_after(60):
        async with _client(nacos_server, credentials) as mcp:
            await _publish(mcp, name, version="1.0.0")
            await _publish(mcp, name, version="2.0.0", path="/v2", latest=True)
            async with (
                mcp.register(name, _A.host, _A.port, version="1.0.0"),
                mcp.register(name, "fd00::2", 8443, version="2.0.0"),
            ):
                first = await _until(mcp, name, _A)
                second = await mcp.get(name)

    assert first.version == "1.0.0"
    assert second is not None
    assert (second.version, [each.url for each in second.endpoints]) == ("2.0.0", ["https://[fd00::2]:8443/v2"])


async def test_closing_the_client_and_cancelling_a_block_remove_the_address(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with anyio.fail_after(60):
        async with _client(nacos_server, credentials) as observer:
            await _publish(observer, name, version="1.0.0")
            async with (
                _client(nacos_server, credentials) as owner,
                owner.register(name, _A.host, _A.port, version="1.0.0"),
            ):
                await _until(observer, name, _A)
                await owner.__aexit__(None, None, None)
                await _until(observer, name)
            with anyio.CancelScope() as scope:
                async with observer.register(name, _B.host, _B.port, version="1.0.0"):
                    await _until(observer, name, _B)
                    scope.cancel()
                    await anyio.sleep_forever()
            await _until(observer, name)


async def test_after_a_lost_connection_the_address_returns(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with anyio.fail_after(90):
        async with (
            TcpProxy(nacos_server.address.host, nacos_server.address.port + 1000) as proxy,
            _client(nacos_server, credentials) as observer,
            _through(proxy, nacos_server, credentials) as owner,
        ):
            await _publish(observer, name, version="1.0.0")
            async with owner.register(name, _A.host, _A.port, version="1.0.0"):
                await _until(observer, name, _A)
                proxy.cut()
                await _until(observer, name)
                proxy.restore()
                await _until(observer, name, _A)


async def test_registering_for_a_version_that_is_not_published_is_refused(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with anyio.fail_after(30):
        async with _client(nacos_server, credentials) as mcp:
            with pytest.raises(ServerError) as unknown:
                async with mcp.register(name, _A.host, _A.port, version="1.0.0"):
                    raise AssertionError
            await _publish(mcp, name, version="1.0.0")
            with pytest.raises(ServerError) as other:
                async with mcp.register(name, _A.host, _A.port, version="2.0.0"):
                    raise AssertionError
            info = await mcp.get(name, version="1.0.0")

    assert (unknown.value.code, other.value.code, info and info.endpoints) == (404, 404, ())


async def test_a_subscription_yields_none_then_the_server_once_it_is_published(
    nacos_server: NacosServer, credentials: PasswordAuth | None, name: str
) -> None:
    with anyio.fail_after(40):
        async with _client(nacos_server, credentials) as mcp, mcp.subscribe(name) as infos:
            first = await anext(infos)
            await _publish(mcp, name, version="1.0.0")
            async with mcp.register(name, _A.host, _A.port, version="1.0.0"):
                # The next read of the subscription comes ten seconds after the first.
                second = await anext(infos)

    assert (first, second) == (
        None,
        McpServerInfo(name=name, version="1.0.0", transport="streamable-http", endpoints=(_A,)),
    )


async def test_the_registry_raises_unsupported_on_nacos_2(
    nacos_server: NacosServer, credentials: PasswordAuth | None
) -> None:
    if nacos_server.version != 2:
        pytest.skip("needs a Nacos 2 server")

    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as mcp:
            healthy = await mcp.is_healthy()
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                await mcp.get("asyncnacos-unsupported")
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                await mcp.publish("asyncnacos-unsupported", version="1.0.0")
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                async with mcp.register("asyncnacos-unsupported", _A.host, _A.port, version="1.0.0"):
                    raise AssertionError
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                async with mcp.subscribe("asyncnacos-unsupported"):
                    raise AssertionError

    assert healthy
