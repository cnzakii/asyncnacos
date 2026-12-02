import anyio
import pytest

from asyncnacos.transport.address import Address
from asyncnacos.transport.servers import StaticServers

pytestmark = pytest.mark.anyio


async def test_addresses_are_parsed_and_deduplicated_in_order() -> None:
    async with StaticServers(["b:9000", Address("a", 8848), "b:9000", "a"]).watch() as servers:
        with anyio.fail_after(5):
            first = await anext(servers)

    assert first == (Address("b", 9000), Address("a", 8848))


def test_an_empty_list_is_rejected() -> None:
    with pytest.raises(ValueError, match="at least one address"):
        StaticServers([])


def test_a_malformed_address_is_rejected() -> None:
    with pytest.raises(ValueError, match="Not a server address"):
        StaticServers(["host:http"])


async def test_watch_yields_the_list_once_and_then_waits() -> None:
    async with StaticServers(["a:1", "b:2"]).watch() as servers:
        with anyio.fail_after(5):
            first = await anext(servers)
        with anyio.move_on_after(0.05) as scope:
            await anext(servers)

    assert first == (Address("a", 1), Address("b", 2))
    assert scope.cancelled_caught
