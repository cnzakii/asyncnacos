"""Properties of the server list that an address server publishes, and of the credentials in its URL."""

import logging
from base64 import b64decode
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from urllib.parse import quote

import anyio
import httpx
from hypothesis import given
from hypothesis import strategies as st
from support.fake_http import FakeHttp, reply

from asyncnacos.exceptions import UnavailableError
from asyncnacos.transport.address import Address
from asyncnacos.transport.http import HttpxTransport
from asyncnacos.transport.servers import AddressServer

_URL = "http://{}@addr.example:8080/nacos/serverlist?namespace=ns"
# Text that cannot occur in anything but a copy of the credentials: the marks make a leak out of any part of it.
_SECRETS = st.text(max_size=12).map(lambda text: "☃Zq7" + text)
_HOSTS = st.from_regex(r"\A[a-z][a-z0-9]{0,6}(\.[a-z][a-z0-9]{0,6}){0,2}\Z") | st.ip_addresses(v=4).map(str)
_ADDRESSES = st.builds(Address, _HOSTS, st.integers(1, 65535))
_BLANKS = st.text(alphabet=" \t", max_size=3)


@contextmanager
def _logged() -> Generator[list[str]]:
    """Collect everything that any logger writes at any level, with the traceback."""
    lines: list[str] = []

    class Collect(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            lines.append(self.format(record))

    root = logging.getLogger()
    handler, level = Collect(), root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    try:
        yield lines
    finally:
        root.removeHandler(handler)
        root.setLevel(level)


def _everything(error: BaseException | None) -> list[str]:
    texts = []
    while error is not None:
        texts += [str(error), repr(error), *map(str, error.args)]
        error = error.__cause__ or error.__context__
    return texts


@given(user=_SECRETS, password=_SECRETS, fail=st.booleans())
def test_credentials_go_in_a_basic_header_and_appear_in_no_url_repr_log_or_error(
    user: str, password: str, fail: bool
) -> None:
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if fail:
            raise httpx.ConnectError("refused", request=request)
        return httpx.Response(200, text="a\n")

    secrets = [user, password, quote(user, safe=""), quote(password, safe="")]
    url = _URL.format(f"{secrets[2]}:{secrets[3]}")

    async def run() -> UnavailableError | None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            try:
                async with AddressServer(url, http=HttpxTransport(client)).watch() as servers:
                    assert await anext(servers) == (Address("a"),)
            except UnavailableError as exc:
                return exc
        return None

    with _logged() as logs:
        error = anyio.run(run)

    assert (error is not None) is fail
    request = requests[0]
    assert request.url.userinfo == b""
    assert b64decode(request.headers["authorization"].removeprefix("Basic ")).decode() == f"{user}:{password}"
    for text in [*logs, *_everything(error), repr(AddressServer(url)), str(request.url)]:
        assert not any(secret in text for secret in secrets)


@given(
    addresses=st.lists(_ADDRESSES, min_size=1, max_size=6),
    blanks=st.lists(_BLANKS, min_size=1, max_size=6),
    newline=st.sampled_from(["\n", "\r\n"]),
)
def test_the_list_holds_each_address_once_in_the_order_of_its_first_line(
    addresses: list[Address], blanks: list[str], newline: str
) -> None:
    lines = [f"{blank}{address}{blank}" for address, blank in zip(addresses, blanks * 6, strict=False)]
    body = newline.join(["", *lines, ""])

    async def run() -> Sequence[Address]:
        async with AddressServer(_URL.format("u:p"), http=FakeHttp(lambda call: reply(body=body))).watch() as servers:
            return await anext(servers)

    assert anyio.run(run) == tuple(dict.fromkeys(addresses))


@given(body=st.binary() | st.text().map(str.encode))
def test_any_body_gives_a_list_of_valid_addresses_or_unavailable(body: bytes) -> None:
    async def run() -> Sequence[Address]:
        async with AddressServer(_URL.format("u:p"), http=FakeHttp(lambda call: reply(body=body))).watch() as servers:
            return await anext(servers)

    try:
        servers = anyio.run(run)
    except UnavailableError:
        return

    assert servers
    assert all(isinstance(address, Address) and 1 <= address.port <= 65535 for address in servers)
