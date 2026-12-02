import shutil
from pathlib import Path

import anyio
import anyio.abc
import httpx
import pytest

from asyncnacos.exceptions import UnavailableError
from asyncnacos.transport.http import HttpResponse, HttpxTransport
from asyncnacos.transport.tls import TLS

pytestmark = pytest.mark.anyio

_DATA = Path(__file__).parents[3] / "data"


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_send_puts_params_in_the_query_and_form_in_the_body() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, text="ok")

    async with _client(handler) as client, HttpxTransport(client) as http:
        answer = await http.send(
            "POST",
            "http://10.0.0.1:8848/nacos/v3/auth/user/login",
            params={"username": "u"},
            form={"password": "p"},
            headers={"accessToken": "t"},
            timeout=1.0,
        )

    (request,) = seen
    assert answer == HttpResponse(200, b"ok")
    assert (request.method, str(request.url)) == ("POST", "http://10.0.0.1:8848/nacos/v3/auth/user/login?username=u")
    assert request.content == b"password=p"
    assert request.headers["accessToken"] == "t"


@pytest.mark.parametrize("status", [401, 404, 500])
async def test_send_returns_any_status_as_is(status: int) -> None:
    async with _client(lambda request: httpx.Response(status, text="no")) as client, HttpxTransport(client) as http:
        answer = await http.send("GET", "http://h:8848/x", timeout=1.0)

    assert answer == HttpResponse(status, b"no")


async def test_a_network_error_raises_unavailable_naming_only_the_origin() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    async with _client(handler) as client, HttpxTransport(client) as http:
        with pytest.raises(UnavailableError) as caught:
            await http.send("GET", "http://user:pw@10.0.0.1:8848/nacos/x?accessToken=secret", timeout=1.0)

    assert caught.value.message == "GET request to http://10.0.0.1:8848 failed: ConnectError"


async def test_a_server_that_does_not_answer_raises_unavailable() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        await anyio.sleep_forever()
        raise AssertionError

    async with _client(handler) as client, HttpxTransport(client) as http:
        with anyio.fail_after(5), pytest.raises(UnavailableError, match=r"h:8848 failed"):
            await http.send("GET", "http://h:8848/x", timeout=0.01)


async def test_a_given_client_stays_open() -> None:
    async with _client(lambda request: httpx.Response(200)) as client:
        async with HttpxTransport(client) as http:
            await http.send("GET", "http://h/x", timeout=1.0)

        assert not client.is_closed


async def test_the_client_it_creates_is_closed_on_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[httpx.AsyncClient] = []

    class Recording(httpx.AsyncClient):
        def __init__(self, **kwargs) -> None:
            super().__init__(**kwargs)
            created.append(self)

    monkeypatch.setattr(httpx, "AsyncClient", Recording)
    async with HttpxTransport() as http:
        pass

    assert [client.is_closed for client in created] == [True]
    with pytest.raises(RuntimeError, match="inside its async with block"):
        await http.send("GET", "http://127.0.0.1:1/x", timeout=1.0)


async def test_send_outside_the_block_is_refused() -> None:
    with pytest.raises(RuntimeError, match="inside its async with block"):
        await HttpxTransport().send("GET", "http://h/x", timeout=1.0)


def test_tls_and_a_given_client_are_exclusive() -> None:
    with pytest.raises(ValueError, match="Configure TLS"):
        HttpxTransport(httpx.AsyncClient(), tls=TLS())


async def test_entering_uses_the_certificates_read_at_construction_not_the_files(tmp_path: Path) -> None:
    shutil.copy(_DATA / "tls_client.pem", tmp_path / "cert.pem")
    shutil.copy(_DATA / "tls_client.key", tmp_path / "key.pem")
    tls = TLS(ca=tmp_path / "cert.pem", cert=tmp_path / "cert.pem", key=tmp_path / "key.pem")
    for name in ("cert.pem", "key.pem"):
        (tmp_path / name).write_text("rotated")

    async with HttpxTransport(tls=tls):
        pass


async def test_the_client_it_creates_ignores_the_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    async def answer(stream: anyio.abc.SocketStream) -> None:
        async with stream:
            await stream.receive()
            await stream.send(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")

    for name in ("NO_PROXY", "no_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    with anyio.fail_after(5):
        async with await anyio.create_tcp_listener(local_host="127.0.0.1") as listener, anyio.create_task_group() as tg:
            tg.start_soon(listener.serve, answer)
            port = listener.extra(anyio.abc.SocketAttribute.local_port)
            async with HttpxTransport() as http:
                response = await http.send("GET", f"http://127.0.0.1:{port}/x", timeout=1.0)
            tg.cancel_scope.cancel()

    assert response == HttpResponse(200, b"ok")
