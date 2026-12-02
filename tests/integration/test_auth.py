from collections.abc import Sequence

import anyio
import pytest
from support.nacos_server import NacosServer

from asyncnacos.auth import PasswordAuth
from asyncnacos.exceptions import AuthError, ServerError
from asyncnacos.protocol import Resource
from asyncnacos.transport.address import Address
from asyncnacos.transport.http import HttpxTransport
from asyncnacos.utils.backoff import Backoff

pytestmark = [pytest.mark.nacos, pytest.mark.anyio]


def _login(auth: PasswordAuth, http: HttpxTransport, servers: Sequence[Address]):
    return auth.login(http, lambda: servers, scheme="http", context_path="/nacos", timeout=5.0, backoff=Backoff())


async def test_the_administrator_logs_in_and_gets_a_token(nacos_server: NacosServer, http: HttpxTransport) -> None:
    if nacos_server.version == 2:
        pytest.skip("the 2.x server of the tests runs without authentication")

    with anyio.fail_after(20):
        async with _login(
            PasswordAuth(nacos_server.username, nacos_server.password), http, [nacos_server.address]
        ) as signer:
            headers = dict(signer.headers(Resource(module="config")))

    assert list(headers) == ["accessToken"]
    assert headers["accessToken"]


async def test_a_wrong_password_raises_auth_error(nacos_server: NacosServer, http: HttpxTransport) -> None:
    if nacos_server.version == 2:
        pytest.skip("the 2.x server of the tests runs without authentication")

    # Before 3.2.4 (alibaba/nacos#15682) the server answers a wrong password with HTTP 500.
    refused, statuses = (ServerError, (500,)) if nacos_server.release < (3, 2, 4) else (AuthError, (401, 403))

    with anyio.fail_after(20), pytest.raises(refused) as caught:
        async with _login(PasswordAuth(nacos_server.username, "wrong"), http, [nacos_server.address]):
            raise AssertionError

    assert caught.value.status in statuses


async def test_a_2x_server_without_authentication_answers_the_login_after_the_v1_fallback(
    nacos_server: NacosServer, http: HttpxTransport
) -> None:
    if nacos_server.version == 3:
        pytest.skip("only a 2.x server lacks the 3.x login path")

    if nacos_server.release < (2, 4):
        # Before 2.4 the server comes with the user nacos, whose password is nacos.
        with anyio.fail_after(20):
            async with _login(PasswordAuth("nacos", "nacos"), http, [nacos_server.address]):
                return

    with anyio.fail_after(20), pytest.raises(ServerError) as caught:
        async with _login(PasswordAuth("nacos", "nacos"), http, [nacos_server.address]):
            raise AssertionError

    assert caught.value.status == 500
