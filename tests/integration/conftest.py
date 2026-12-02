"""Fixtures of the tests that run against the real Nacos server named by ASYNCNACOS_TEST_NACOS."""

import os
from collections.abc import AsyncIterator

import httpx
import pytest
from support.nacos_server import NacosServer

from asyncnacos.auth import PasswordAuth
from asyncnacos.transport.address import Address
from asyncnacos.transport.http import HttpxTransport

_ADMIN_PASSWORD = "asyncnacos-test-password"


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if os.environ.get("ASYNCNACOS_TEST_NACOS"):
        return

    skip = pytest.mark.skip(reason="ASYNCNACOS_TEST_NACOS is not set")
    for item in items:
        if "nacos" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session", autouse=True)
async def one_event_loop() -> AsyncIterator[None]:
    """Run every integration test on one event loop.

    gRPC hands a late event of a call to the loop that made the call, from whichever loop polls next; when an
    earlier test closed that loop, the test running then fails with "Event loop is closed".
    """
    # Yielding, not returning, keeps the loop of AnyIO open until the session ends.
    yield  # noqa: PT022


@pytest.fixture(scope="session")
def nacos_server() -> NacosServer:
    """Describe the server, setting the administrator password of a 3.x server on first use."""
    address = Address.parse(os.environ["ASYNCNACOS_TEST_NACOS"])
    # 3.x starts without an administrator; 2.x has no such endpoint and answers 404.
    response = httpx.post(f"http://{address}/nacos/v3/auth/user/admin", data={"password": _ADMIN_PASSWORD})
    if response.status_code == 404:
        state = httpx.get(f"http://{address}/nacos/v1/console/server/state").raise_for_status().json()
        release = _release(state["version"])
        return NacosServer(address=address, username="nacos", password="nacos", version=2, release=release)

    response.raise_for_status()
    # A server whose administrator is already set answers code 409.
    code = response.json()["code"]
    assert code in (0, 409), f"Could not set the administrator password: code {code}"
    state = httpx.get(f"http://{address}/nacos/v3/admin/core/state").raise_for_status().json()
    release = _release(state["data"]["version"])
    return NacosServer(address=address, username="nacos", password=_ADMIN_PASSWORD, version=3, release=release)


def _release(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split("-")[0].split("."))


@pytest.fixture
def credentials(nacos_server: NacosServer) -> PasswordAuth | None:
    """The credentials a client of the server needs: the administrator on 3.x, none on 2.x, which needs no login."""
    if nacos_server.version == 2:
        return None

    return PasswordAuth(nacos_server.username, nacos_server.password)


@pytest.fixture
async def http() -> AsyncIterator[HttpxTransport]:
    """An HttpxTransport with a client of its own."""
    async with HttpxTransport() as transport:
        yield transport
