import logging
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager
from urllib.parse import urlsplit

import anyio
import msgspec
import pytest
from support.fake_http import FakeHttp, HttpCall, reply
from support.helpers import FAST
from support.tasks import library_tasks, wait_all_tasks_blocked

from asyncnacos.auth import PasswordAuth
from asyncnacos.auth.password import _Token
from asyncnacos.exceptions import AuthError, ServerError, UnavailableError
from asyncnacos.protocol import Resource
from asyncnacos.transport.address import Address
from asyncnacos.transport.http import HttpResponse
from asyncnacos.transport.rpc import Signer
from asyncnacos.utils.failure import report_recovery

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_A = Address("10.0.0.1")
_B = Address("10.0.0.2")
_RESOURCE = Resource(module="config")
_V3 = "/nacos/v3/auth/user/login"
_V1 = "/nacos/v1/auth/users/login"

Route = int | bytes | Mapping[str, object] | UnavailableError


def _token(value: str = "tok", ttl: int | None = 18000) -> Mapping[str, object]:
    token = {"accessToken": value, "username": "u"}
    return token if ttl is None else {**token, "tokenTtl": ttl}


def _server(routes: dict[tuple[str, str], Route]) -> FakeHttp:
    """Answer each login by the host and path of its URL."""

    return FakeHttp(lambda call: _reply(routes[_target(call)]))


def _reply(route: Route) -> HttpResponse | UnavailableError:
    if isinstance(route, UnavailableError):
        return route
    if isinstance(route, int):
        return reply(route)
    if isinstance(route, bytes):
        return reply(body=route)
    return reply(body=msgspec.json.encode(route))


def _target(call: HttpCall) -> tuple[str, str]:
    parts = urlsplit(call.url)
    return parts.hostname or "", parts.path


def _login(
    auth: PasswordAuth, http: FakeHttp, *servers: Address, scheme: str = "http"
) -> AbstractAsyncContextManager[Signer]:
    return auth.login(http, lambda: servers, scheme=scheme, context_path="/nacos", timeout=1.0, backoff=FAST)


async def test_entering_logs_in_with_the_username_in_the_query_and_the_password_in_the_form() -> None:
    http = _server({("10.0.0.1", _V3): _token()})

    async with _login(PasswordAuth("u", "p w"), http, _A, scheme="https") as signer:
        headers = signer.headers(_RESOURCE)

    assert http.calls == [
        HttpCall(
            method="POST",
            url="https://10.0.0.1:8848/nacos/v3/auth/user/login",
            params={"username": "u"},
            form={"password": "p w"},
            headers={},
        )
    ]
    assert headers == {"accessToken": "tok"}


@pytest.mark.parametrize("status", [404, 501])
async def test_a_missing_v3_path_falls_back_to_v1_which_the_renewal_remembers(status: int) -> None:
    http = _server({("10.0.0.1", _V3): status, ("10.0.0.1", _V1): _token(ttl=0)})

    async with _login(PasswordAuth("u", "p", min_relogin=0), http, _A) as signer:
        signer.refresh()
        await http.received(3)

    assert [_target(call) for call in http.calls] == [("10.0.0.1", _V3), ("10.0.0.1", _V1), ("10.0.0.1", _V1)]


async def test_a_remembered_v1_path_that_goes_missing_falls_back_to_v3() -> None:
    routes: dict[tuple[str, str], Route] = {("10.0.0.1", _V3): 404, ("10.0.0.1", _V1): _token(ttl=0)}
    http = _server(routes)

    async with _login(PasswordAuth("u", "p", min_relogin=0), http, _A) as signer:
        routes.update({("10.0.0.1", _V3): _token(ttl=0), ("10.0.0.1", _V1): 404})
        signer.refresh()
        await http.received(4)

    assert [_target(call) for call in http.calls[2:]] == [("10.0.0.1", _V1), ("10.0.0.1", _V3)]


async def test_a_server_without_either_login_path_fails_entering() -> None:
    http = _server({("10.0.0.1", _V3): 404, ("10.0.0.1", _V1): 404})

    with pytest.raises(ServerError, match="HTTP 404"):
        async with _login(PasswordAuth("u", "p"), http, _A):
            raise AssertionError

    assert [_target(call) for call in http.calls] == [("10.0.0.1", _V3), ("10.0.0.1", _V1)]


@pytest.mark.parametrize("status", [401, 403])
async def test_refused_credentials_fail_entering_without_trying_the_next_server(status: int) -> None:
    http = _server({("10.0.0.1", _V3): status, ("10.0.0.2", _V3): _token()})

    with pytest.raises(AuthError, match=f"HTTP {status}") as caught:
        async with _login(PasswordAuth("u", "p"), http, _A, _B):
            raise AssertionError

    assert caught.value.status == status
    assert [_target(call) for call in http.calls] == [("10.0.0.1", _V3)]


@pytest.mark.parametrize("failure", [UnavailableError("down"), 500, b"not json"], ids=["network", "5xx", "bad-body"])
async def test_a_failing_server_is_skipped_for_the_next(failure: Route) -> None:
    http = _server({("10.0.0.1", _V3): failure, ("10.0.0.2", _V3): _token()})

    async with _login(PasswordAuth("u", "p"), http, _A, _B) as signer:
        headers = signer.headers(_RESOURCE)

    assert [_target(call) for call in http.calls] == [("10.0.0.1", _V3), ("10.0.0.2", _V3)]
    assert headers == {"accessToken": "tok"}


async def test_a_server_skipped_at_login_leaves_no_failure_for_the_recovery_of_the_caller_to_report(
    caplog: pytest.LogCaptureFixture,
) -> None:
    http = _server({("10.0.0.1", _V3): UnavailableError("down"), ("10.0.0.2", _V3): _token()})

    with caplog.at_level(logging.INFO, "asyncnacos"):
        async with _login(PasswordAuth("u", "p"), http, _A, _B):
            # The task that logged in goes on to succeed at something else, as a lock acquisition does.
            report_recovery()

    assert [record.getMessage() for record in caplog.records if "ecover" in record.getMessage()] == []
    assert "Could not log in to 10.0.0.1:8848; trying the next server: down" in caplog.messages


async def test_an_answer_without_a_token_fails_entering() -> None:
    http = _server({("10.0.0.1", _V3): {"username": "u"}})

    with pytest.raises(AuthError, match="no access token"):
        async with _login(PasswordAuth("u", "p"), http, _A):
            raise AssertionError


async def test_entering_raises_unavailable_when_no_server_answers() -> None:
    http = _server({("10.0.0.1", _V3): UnavailableError("down"), ("10.0.0.2", _V3): UnavailableError("down")})

    with pytest.raises(UnavailableError, match="No server answered the login"):
        async with _login(PasswordAuth("u", "p"), http, _A, _B):
            raise AssertionError


async def test_entering_raises_the_server_failure_when_servers_answer_without_logging_in() -> None:
    http = _server({("10.0.0.1", _V3): UnavailableError("down"), ("10.0.0.2", _V3): 500})

    with pytest.raises(ServerError, match="HTTP 500") as caught:
        async with _login(PasswordAuth("u", "p"), http, _A, _B):
            raise AssertionError

    assert (caught.value.status, caught.value.code) == (500, None)


async def test_a_token_is_renewed_before_it_expires() -> None:
    http = _server_answering([_token("t1", ttl=1), _token("t2")])

    with anyio.fail_after(5):
        async with _login(PasswordAuth("u", "p"), http, _A) as signer:
            logged_in = anyio.current_time()
            await http.received(2)
            renewed = anyio.current_time() - logged_in
            await wait_all_tasks_blocked()
            headers = signer.headers(_RESOURCE)

    # The renewal waits most of the lifetime, so that the clients of a server do not log in at once.
    assert 0.75 < renewed < 1
    assert headers == {"accessToken": "t2"}


@pytest.mark.parametrize("ttl", [0, None], ids=["zero", "missing"])
async def test_a_token_without_a_lifetime_is_renewed_only_when_refused(ttl: int | None) -> None:
    http = _server_answering([_token("t1", ttl=ttl), _token("t2", ttl=ttl)])

    with anyio.fail_after(5):
        async with _login(PasswordAuth("u", "p", min_relogin=0), http, _A) as signer:
            await wait_all_tasks_blocked()
            unrefused = len(http.calls)
            signer.refresh()
            await http.received(2)

    assert unrefused == 1


async def test_a_failed_renewal_keeps_the_token_and_a_later_one_replaces_it() -> None:
    answers: list[Route] = [_token("t1", ttl=0), 500, _token("t2", ttl=3600)]
    http = _server_answering(answers)

    async with _login(PasswordAuth("u", "p", min_relogin=0), http, _A) as signer:
        first = signer.headers(_RESOURCE)
        signer.refresh()
        await http.received(2)
        during = signer.headers(_RESOURCE)
        await http.received(3)
        last = signer.headers(_RESOURCE)

    assert (first, during, last) == ({"accessToken": "t1"}, {"accessToken": "t1"}, {"accessToken": "t2"})


async def test_leaving_stops_the_renewal() -> None:
    http = _server({("10.0.0.1", _V3): _token(ttl=0)})

    async with _login(PasswordAuth("u", "p", min_relogin=0), http, _A) as signer:
        signer.refresh()
        await http.received(2)

    assert library_tasks() == []


async def test_a_refresh_logs_in_again_at_once() -> None:
    http = _server_answering([_token("t1"), _token("t2")])

    with anyio.fail_after(5):
        async with _login(PasswordAuth("u", "p", min_relogin=0), http, _A) as signer:
            signer.refresh()
            await http.received(2)
            await wait_all_tasks_blocked()
            renewed = signer.headers(_RESOURCE)

    assert renewed == {"accessToken": "t2"}


async def test_a_refresh_sooner_than_min_relogin_after_the_last_login_is_ignored() -> None:
    http = _server_answering([_token("t1"), _token("t2")])

    with anyio.fail_after(5):
        async with _login(PasswordAuth("u", "p", min_relogin=60), http, _A) as signer:
            signer.refresh()
            await wait_all_tasks_blocked()
            calls = len(http.calls)

    assert calls == 1


def test_min_relogin_must_not_be_negative() -> None:
    with pytest.raises(ValueError, match="must not be negative"):
        PasswordAuth("u", "p", min_relogin=-1)


def test_repr_hides_the_password() -> None:
    assert "hunter2" not in repr(PasswordAuth("u", "hunter2"))


def _server_answering(answers: list[Route]) -> FakeHttp:
    """Answer the logins with the next of `answers`, and with the last one once they run out."""
    remaining = list(answers)

    def answer(call: HttpCall) -> HttpResponse | UnavailableError:
        return _reply(remaining.pop(0) if len(remaining) > 1 else remaining[0])

    return FakeHttp(answer)


async def test_the_repr_of_the_signer_hides_the_token() -> None:
    assert repr(_Token("secret-token", 5.0)) == "_Token(...)"


def test_the_username_is_exposed_and_the_password_is_not() -> None:
    auth = PasswordAuth("u", "secret")

    assert (auth.username, "secret" in repr(auth), hasattr(auth, "password")) == ("u", False, False)
