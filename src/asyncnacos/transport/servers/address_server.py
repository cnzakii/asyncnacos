"""AddressServer, the server list that an address server publishes."""

import logging
from base64 import b64encode
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from urllib.parse import unquote, urlsplit

import anyio

from asyncnacos.exceptions import UnavailableError
from asyncnacos.utils.background import background
from asyncnacos.utils.failure import report_failure, report_recovery
from asyncnacos.utils.latest import Latest

from ..address import Address
from ..http.base import HttpTransport
from ..http.httpx import HttpxTransport

__all__ = ["AddressServer"]

_logger = logging.getLogger(__name__)


class AddressServer:
    """The server list that an address server publishes, polled at an interval."""

    def __init__(
        self, url: str, *, refresh: float = 30.0, timeout: float = 3.0, http: HttpTransport | None = None
    ) -> None:
        """Name the address server.

        Args:
            url: The full URL of the list, with scheme, context path and query such as `namespace`. The answer is
                plain text with one `host[:port]` per line. Credentials in the URL, as in
                `http://user:password@host/...`, are sent in an `Authorization: Basic` header, and the URL is
                requested, shown and logged without them.
            refresh: Seconds between polls.
            timeout: Seconds that each poll may take.
            http: The transport to poll with, which the caller keeps open around every `watch`. None creates an
                HttpxTransport for the duration of each `watch` context. The `tls` of a client does not apply to
                the address server: one whose certificate a private CA signed needs
                `http=HttpxTransport(tls=TLS(ca=...))`.

        Raises:
            ValueError: `refresh` or `timeout` is not positive.
        """
        if refresh <= 0 or timeout <= 0:
            raise ValueError("refresh and timeout must be positive")

        parts = urlsplit(url)
        self._url = parts._replace(netloc=parts.netloc.rpartition("@")[2]).geturl()
        self._headers: Mapping[str, str] = {}
        if "@" in parts.netloc:
            credentials = f"{unquote(parts.username or '')}:{unquote(parts.password or '')}"
            self._headers = {"Authorization": f"Basic {b64encode(credentials.encode()).decode()}"}
        self._refresh = refresh
        self._timeout = timeout
        self._http = http

    @asynccontextmanager
    async def watch(self) -> AsyncGenerator[AsyncIterator[Sequence[Address]]]:
        """Fetch the list, then poll for changes while the context is open.

        The iterator yields the first list, then a list only when its servers differ from the last one. A failed
        poll keeps the old list and logs a warning. A slow reader gets the latest list only.

        Raises:
            UnavailableError: The first fetch failed or returned no server.
        """
        async with AsyncExitStack() as stack:
            http = await stack.enter_async_context(HttpxTransport()) if self._http is None else self._http
            latest: Latest[Sequence[Address]] = Latest(await _fetch(http, self._url, self._headers, self._timeout))
            await stack.enter_async_context(
                background(_poll, http, self._url, self._headers, self._timeout, self._refresh, latest)
            )
            yield await stack.enter_async_context(aclosing(aiter(latest)))

    def __repr__(self) -> str:
        return f"AddressServer({self._url.partition('?')[0]!r}, refresh={self._refresh})"


async def _poll(
    http: HttpTransport,
    url: str,
    headers: Mapping[str, str],
    timeout: float,
    refresh: float,
    latest: Latest[Sequence[Address]],
) -> None:
    while True:
        await anyio.sleep(refresh)
        try:
            addresses = await _fetch(http, url, headers, timeout)
        except Exception as exc:
            report_failure(exc, "refresh the server list; keeping the old one")
            continue
        report_recovery()
        if set(addresses) != set(latest.value):
            _logger.info("The server list changed to %s", ", ".join(str(address) for address in addresses))
            latest.publish(addresses)


async def _fetch(http: HttpTransport, url: str, headers: Mapping[str, str], timeout: float) -> tuple[Address, ...]:
    response = await http.send("GET", url, headers=headers, timeout=timeout)
    if response.status != 200:
        raise UnavailableError(f"The address server answered HTTP {response.status}", status=response.status)
    try:
        lines = [line.strip() for line in response.body.decode().splitlines()]
        addresses = tuple(dict.fromkeys(Address.parse(line) for line in lines if line))
    except ValueError as exc:
        raise UnavailableError(f"The address server sent an invalid list: {exc}") from exc
    if not addresses:
        raise UnavailableError("The address server sent an empty list")
    return addresses
