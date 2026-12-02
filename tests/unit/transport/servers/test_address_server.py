import logging
from collections.abc import Callable

import anyio
import pytest
from support.fake_http import FakeHttp, HttpCall, reply
from support.tasks import library_tasks

from asyncnacos.exceptions import UnavailableError
from asyncnacos.transport.address import Address
from asyncnacos.transport.http import HttpResponse
from asyncnacos.transport.servers import AddressServer

pytestmark = pytest.mark.anyio

_URL = "http://addr.example:8080/nacos/serverlist?namespace=ns"


def _script(*replies: HttpResponse | UnavailableError) -> Callable[[HttpCall], HttpResponse | UnavailableError]:
    """Answer each request with the next reply, and with the last one once the script ends."""
    remaining = list(replies)

    def answer(call: HttpCall) -> HttpResponse | UnavailableError:
        return remaining.pop(0) if len(remaining) > 1 else remaining[0]

    return answer


@pytest.mark.parametrize("refresh", [0, -1.0])
def test_refresh_must_be_positive(refresh: float) -> None:
    with pytest.raises(ValueError, match="must be positive"):
        AddressServer(_URL, refresh=refresh)


async def test_watch_gets_the_url_and_parses_one_address_per_line() -> None:
    http = FakeHttp(_script(reply(body="10.0.0.2:9000\n\n  10.0.0.1  \n10.0.0.2:9000\n")))

    async with AddressServer(_URL, http=http).watch() as servers:
        with anyio.fail_after(5):
            first = await anext(servers)

    assert first == (Address("10.0.0.2", 9000), Address("10.0.0.1", 8848))
    assert [(call.method, call.url) for call in http.calls] == [("GET", _URL)]


@pytest.mark.parametrize(
    ("answer", "match"),
    [
        (reply(503), "HTTP 503"),
        (reply(body="\n \n"), "empty list"),
        (reply(body="host:http"), "invalid list"),
        (UnavailableError("GET request to http://addr.example:8080 failed: ConnectError"), "ConnectError"),
    ],
    ids=["status", "empty", "malformed", "network"],
)
async def test_watch_raises_unavailable_when_the_first_fetch_fails(
    answer: HttpResponse | UnavailableError, match: str
) -> None:
    with pytest.raises(UnavailableError, match=match):
        async with AddressServer(_URL, http=FakeHttp(_script(answer))).watch():
            raise AssertionError


async def test_watch_yields_only_when_the_servers_changed() -> None:
    http = FakeHttp(_script(reply(body="a\nb"), reply(body="b\na"), reply(body="a\nc")))

    async with AddressServer(_URL, refresh=0.001, http=http).watch() as servers:
        with anyio.fail_after(5):
            first = await anext(servers)
            second = await anext(servers)

    assert (first, second) == ((Address("a"), Address("b")), (Address("a"), Address("c")))
    assert len(http.calls) >= 3


async def test_failed_refreshes_keep_the_old_list_and_warn_once_until_one_succeeds(
    caplog: pytest.LogCaptureFixture,
) -> None:
    http = FakeHttp(_script(reply(body="a"), reply(500), UnavailableError("down"), reply(body="b")))
    caplog.set_level(logging.DEBUG, logger="asyncnacos.utils.failure")

    async with AddressServer(_URL, refresh=0.001, http=http).watch() as servers:
        with anyio.fail_after(5):
            first = await anext(servers)
            second = await anext(servers)

    reports = [record.levelno for record in caplog.records if record.name == "asyncnacos.utils.failure"]
    assert (first, second) == ((Address("a"),), (Address("b"),))
    assert reports == [logging.WARNING, logging.DEBUG, logging.INFO]


async def test_a_slow_reader_gets_the_latest_list_only() -> None:
    http = FakeHttp(_script(reply(body="a"), reply(body="b"), reply(body="c")))

    async with AddressServer(_URL, refresh=0.001, http=http).watch() as servers:
        with anyio.fail_after(5):
            first = await anext(servers)
            await http.received(4)
            latest = await anext(servers)

    assert (first, latest) == ((Address("a"),), (Address("c"),))


async def test_leaving_the_watch_stops_the_poll() -> None:
    http = FakeHttp(_script(reply(body="a")))

    async with AddressServer(_URL, refresh=0.001, http=http).watch() as servers:
        with anyio.fail_after(5):
            await anext(servers)
            await http.received(2)

    calls = len(http.calls)
    await anyio.sleep(0.02)
    assert library_tasks() == []
    assert len(http.calls) == calls


async def test_a_refresh_that_raises_another_exception_keeps_the_old_list_and_logs_an_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    replies = iter([reply(body="a"), LookupError("bug"), reply(body="b")])

    def answer(call: HttpCall) -> HttpResponse:
        result = next(replies, reply(body="b"))
        if isinstance(result, LookupError):
            raise result
        return result

    async with AddressServer(_URL, refresh=0.001, http=FakeHttp(answer)).watch() as servers:
        with anyio.fail_after(5):
            first = await anext(servers)
            second = await anext(servers)

    assert (first, second) == ((Address("a"),), (Address("b"),))
    assert [record.levelno for record in caplog.records] == [logging.ERROR]


async def test_credentials_in_the_url_go_in_a_basic_header_and_nowhere_else() -> None:
    http = FakeHttp(_script(reply(body="a")))
    server = AddressServer("http://us%40er:p%3Ass@addr.example:8080/nacos/serverlist?namespace=ns", http=http)

    async with server.watch() as servers:
        with anyio.fail_after(5):
            await anext(servers)

    assert http.calls == [
        HttpCall(method="GET", url=_URL, params={}, form={}, headers={"Authorization": "Basic dXNAZXI6cDpzcw=="})
    ]
    assert repr(server) == "AddressServer('http://addr.example:8080/nacos/serverlist', refresh=30.0)"
