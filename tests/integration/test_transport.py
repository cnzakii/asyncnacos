from collections.abc import AsyncGenerator, Sequence
from contextlib import AsyncExitStack, aclosing, asynccontextmanager

import anyio
import pytest
from support.helpers import unanswered
from support.nacos_server import NacosServer

from asyncnacos.auth import PasswordAuth
from asyncnacos.exceptions import AuthError, ServerError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.abilities import FUZZY_WATCH, LOCK
from asyncnacos.protocol.messages.config import ConfigQueryRequest
from asyncnacos.protocol.messages.connection import HealthCheckRequest, HealthCheckResponse
from asyncnacos.transport.address import Address
from asyncnacos.transport.grpc import connect_grpc
from asyncnacos.transport.http import HttpxTransport
from asyncnacos.transport.rpc import Rpc
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

pytestmark = [pytest.mark.nacos, pytest.mark.anyio]

_MISSING = Resource(module="config", group="DEFAULT_GROUP", name="asyncnacos-missing")


@asynccontextmanager
async def _connect(nacos_server: NacosServer, http: HttpxTransport, auth: PasswordAuth | None) -> AsyncGenerator[Rpc]:
    servers: Latest[Sequence[Address]] = Latest([nacos_server.address])
    async with AsyncExitStack() as stack:
        signer = None
        if auth is not None:
            signer = await stack.enter_async_context(
                auth.login(
                    http, lambda: servers.value, scheme="http", context_path="/nacos", timeout=3.0, backoff=Backoff()
                )
            )
        yield await stack.enter_async_context(
            connect_grpc(module="config", servers=servers, handle=unanswered, signer=signer, timeout=10.0)
        )


async def test_a_health_check_round_trips_and_the_abilities_match_the_version(
    nacos_server: NacosServer, http: HttpxTransport
) -> None:
    with anyio.fail_after(20):
        async with _connect(nacos_server, http, None) as rpc:
            response = await rpc.request(HealthCheckRequest(), resource=Resource(module="config"))
            abilities = await rpc.abilities()

    expected = nacos_server.version == 3
    assert response == HealthCheckResponse(request_id=response.request_id)
    assert (abilities.get(FUZZY_WATCH, False), abilities.get(LOCK, False)) == (expected, expected)
    # Every supported server takes persistent instances over gRPC, which the client relies on.
    assert abilities.get("supportPersistentInstanceByGrpc") is True


async def test_a_missing_config_raises_server_error_300_with_valid_credentials(
    nacos_server: NacosServer, http: HttpxTransport, credentials: PasswordAuth | None
) -> None:
    query = ConfigQueryRequest(data_id=_MISSING.name, group=_MISSING.group, tenant="")

    with anyio.fail_after(20):
        async with _connect(nacos_server, http, credentials) as rpc:
            with pytest.raises(ServerError) as caught:
                await rpc.request(query, resource=_MISSING)

    assert (type(caught.value), caught.value.code) == (ServerError, 300)


async def test_a_request_without_a_token_is_refused_when_authentication_is_on(
    nacos_server: NacosServer, http: HttpxTransport
) -> None:
    if nacos_server.version == 2:
        pytest.skip("the 2.x server of the tests runs without authentication")
    query = ConfigQueryRequest(data_id=_MISSING.name, group=_MISSING.group, tenant="")

    with anyio.fail_after(20):
        async with _connect(nacos_server, http, None) as rpc:
            with pytest.raises(AuthError) as caught:
                await rpc.request(query, resource=_MISSING)

    assert caught.value.code == 403


async def test_concurrent_connections_get_distinct_connection_ids(
    nacos_server: NacosServer, http: HttpxTransport
) -> None:
    with anyio.fail_after(20):
        async with _connect(nacos_server, http, None) as first, _connect(nacos_server, http, None) as second:
            ids = [await _session_id(first), await _session_id(second)]

    assert ids[0] != ids[1]


async def _session_id(rpc: Rpc) -> str:
    async with aclosing(rpc.sessions()) as sessions:
        return (await anext(sessions)).id
