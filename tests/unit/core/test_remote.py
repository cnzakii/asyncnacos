from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any, Literal

import anyio
import msgspec
import pytest
from support.fake_http import FakeHttp, reply
from support.fake_nacos import PORT_OFFSET, SERVER_ABILITIES, FakeNacos
from support.helpers import unanswered
from support.tasks import wait_all_tasks_blocked

from asyncnacos.config import ConfigClient
from asyncnacos.core.args import Settings
from asyncnacos.core.remote import open_remote
from asyncnacos.exceptions import AuthError
from asyncnacos.lock import LockClient
from asyncnacos.naming import NamingClient
from asyncnacos.protocol import Request, Resource, Response
from asyncnacos.protocol.messages.config import ConfigChangeNotifyRequest
from asyncnacos.protocol.messages.connection import (
    ClientDetectionRequest,
    ClientDetectionResponse,
    HealthCheckRequest,
    HealthCheckResponse,
    SetupAckRequest,
)
from asyncnacos.protocol.messages.lock import LockNotificationRequest
from asyncnacos.protocol.messages.naming import NotifySubscriberRequest
from asyncnacos.transport.address import Address
from asyncnacos.transport.http import HttpxTransport
from asyncnacos.transport.http.base import HttpTransport
from asyncnacos.transport.rpc import Signer
from asyncnacos.transport.tls import TLS
from asyncnacos.utils.backoff import Backoff

pytestmark = pytest.mark.anyio

_RESOURCE = Resource(module="naming", group="g", name="s")


class _Servers:
    """A ServerSource of fixed addresses that records whether its watch is open."""

    def __init__(self, *addresses: Address) -> None:
        self.addresses = addresses
        self.open = False

    @asynccontextmanager
    async def watch(self) -> AsyncGenerator[AsyncIterator[Sequence[Address]]]:
        self.open = True
        try:
            yield _forever(self.addresses)
        finally:
            self.open = False


async def _forever(addresses: Sequence[Address]) -> AsyncGenerator[Sequence[Address]]:
    yield addresses
    await anyio.sleep_forever()


class _Token:
    def headers(self, resource: Resource) -> Mapping[str, str]:
        return {"accessToken": f"token-{resource.name}"}

    def refresh(self) -> None:
        pass


class _Auth:
    """An AuthProvider that records what its login is given, and refuses it when told to."""

    def __init__(self, *, refuse: bool = False) -> None:
        self.refuse = refuse
        self.given: tuple[HttpTransport, list[Address]] | None = None
        self.scheme = ""
        self.token = _Token()

    @asynccontextmanager
    async def login(
        self,
        http: HttpTransport,
        servers: Callable[[], Sequence[Address]],
        *,
        scheme: str,
        context_path: str,
        timeout: float,
        backoff: Backoff,
    ) -> AsyncGenerator[Signer]:
        self.given = (http, list(servers()))
        self.scheme = scheme
        if self.refuse:
            raise AuthError("refused")
        yield self.token


def _settings(servers: _Servers, auth: _Auth, http: HttpTransport) -> Settings:
    return Settings(servers=servers, auth=auth, http=http, grpc_port_offset=PORT_OFFSET, timeout=2.0)


async def test_the_login_gets_the_transport_and_the_servers_and_signs_the_grpc_requests(nacos: FakeNacos) -> None:
    servers = _Servers(nacos.address)
    auth = _Auth()
    http = FakeHttp(lambda call: reply())

    with anyio.fail_after(5):
        async with open_remote("config", _settings(servers, auth, http), handle=unanswered) as rpc:
            await rpc.request(HealthCheckRequest(), resource=_RESOURCE)
        still_open = servers.open

    assert auth.given == (http, [nacos.address])
    assert nacos.received[-1].headers == {"accessToken": "token-s"}
    assert still_open is False


async def test_a_refused_login_closes_the_server_list_and_raises(nacos: FakeNacos) -> None:
    servers = _Servers(nacos.address)

    with anyio.fail_after(5), pytest.raises(AuthError, match="refused"):
        async with open_remote(
            "config", _settings(servers, _Auth(refuse=True), FakeHttp(lambda call: reply())), handle=unanswered
        ):
            raise AssertionError("opened")

    assert servers.open is False


class _BrokenServers(_Servers):
    """A ServerSource whose iterator breaks its contract by raising after the first list."""

    @asynccontextmanager
    async def watch(self) -> AsyncGenerator[AsyncIterator[Sequence[Address]]]:
        yield _broken(self.addresses)


async def _broken(addresses: Sequence[Address]) -> AsyncGenerator[Sequence[Address]]:
    yield addresses
    raise LookupError("bug")


async def test_a_server_source_that_raises_is_logged_and_the_last_list_is_kept(
    nacos: FakeNacos, caplog: pytest.LogCaptureFixture
) -> None:
    servers = _BrokenServers(nacos.address)

    with anyio.fail_after(5):
        async with open_remote(
            "config", _settings(servers, _Auth(), FakeHttp(lambda call: reply())), handle=unanswered
        ) as rpc:
            await wait_all_tasks_blocked()
            response = await rpc.request(HealthCheckRequest(), resource=_RESOURCE)

    assert response == HealthCheckResponse()
    assert "Could not follow the server list; keeping the last one" in caplog.messages


class _MovingServers(_Servers):
    """A ServerSource whose list moves from its first address to the others, then ends."""

    @asynccontextmanager
    async def watch(self) -> AsyncGenerator[AsyncIterator[Sequence[Address]]]:
        yield _moving(self.addresses)


async def _moving(addresses: Sequence[Address]) -> AsyncGenerator[Sequence[Address]]:
    yield addresses[:1]
    yield addresses[1:]


async def test_the_connection_follows_the_server_list_and_keeps_the_last_one_once_it_ends() -> None:
    async with FakeNacos() as first, FakeNacos() as second:
        servers = _MovingServers(first.address, second.address)
        with anyio.fail_after(5):
            async with open_remote(
                "config", _settings(servers, _Auth(), FakeHttp(lambda call: reply())), handle=unanswered
            ) as rpc:
                await second.connected()
                response = await rpc.request(HealthCheckRequest(), resource=_RESOURCE)

    assert response == HealthCheckResponse()


@pytest.mark.parametrize(
    ("tls", "http_scheme", "expected"),
    [
        pytest.param(None, None, "http", id="plaintext"),
        pytest.param(TLS(), None, "https", id="follows-tls"),
        pytest.param(TLS(), "http", "http", id="plain-http-beside-grpc-tls"),
        pytest.param(None, "https", "https", id="https-beside-plaintext-grpc"),
    ],
)
async def test_the_http_scheme_is_chosen_apart_from_the_grpc_tls(
    tls: TLS | None, http_scheme: Literal["http", "https"] | None, expected: str
) -> None:
    auth = _Auth(refuse=True)
    settings = Settings(servers=_Servers(Address("h")), auth=auth, http=FakeHttp(lambda call: reply()), tls=tls)
    if http_scheme is not None:
        settings = msgspec.structs.replace(settings, http_scheme=http_scheme)

    with anyio.fail_after(5), pytest.raises(AuthError):
        async with open_remote("naming", settings, handle=unanswered):
            raise AssertionError("opened")

    assert auth.scheme == expected


async def test_without_a_transport_the_login_gets_an_httpx_transport_with_the_tls(nacos: FakeNacos) -> None:
    auth = _Auth()
    settings = Settings(servers=_Servers(nacos.address), auth=auth, grpc_port_offset=PORT_OFFSET, timeout=2.0)

    with anyio.fail_after(5):
        async with open_remote("config", settings, handle=unanswered):
            pass

    assert auth.given is not None
    assert isinstance(auth.given[0], HttpxTransport)


@pytest.mark.parametrize(
    ("client_type", "push"),
    [
        (ConfigClient, ConfigChangeNotifyRequest(data_id="d", group="g")),
        (NamingClient, NotifySubscriberRequest()),
        (LockClient, LockNotificationRequest()),
    ],
)
async def test_a_push_that_arrives_before_the_client_is_ready_is_ignored(
    nacos: FakeNacos, client_type: type[ConfigClient | NamingClient | LockClient], push: Request[Any]
) -> None:
    nacos.acknowledge = False

    async def push_then_acknowledge() -> None:
        connection = await nacos.connected()
        await connection.send(push)
        await connection.send(SetupAckRequest(ability_table=dict(SERVER_ABILITIES)))

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(push_then_acknowledge)
            async with client_type(servers=[str(nacos.address)], grpc_port_offset=PORT_OFFSET, timeout=2.0):
                # The client answers pushes in order, so an answer to the early one would come first.
                await (await nacos.connected()).push(ClientDetectionRequest())

    answers = [type(each.message) for each in nacos.received if isinstance(each.message, Response)]
    assert answers == [ClientDetectionResponse]
