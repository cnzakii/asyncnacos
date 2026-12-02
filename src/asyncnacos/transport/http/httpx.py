"""HttpxTransport, the HttpTransport built on httpx."""

import logging
from collections.abc import Mapping
from contextlib import AsyncExitStack
from types import TracebackType
from typing import Self
from urllib.parse import urlsplit

import anyio
import httpx

from asyncnacos.exceptions import UnavailableError

from ..tls import TLS
from .base import HttpResponse

__all__ = ["HttpxTransport"]

_logger = logging.getLogger(__name__)


class HttpxTransport:
    """An HttpTransport that sends through an httpx client, used as an async context manager.

    Entering creates the httpx client unless one was given; exiting closes only a client it created.

    httpcore, which httpx sends through, logs the headers of each answer at debug level, among them the access
    token that a Nacos login returns in its `Authorization` header. To see the debug log of the client, enable
    debug on the `asyncnacos` logger, not on `httpcore`, `httpx` or the root logger.
    """

    def __init__(self, client: httpx.AsyncClient | None = None, *, tls: TLS | None = None) -> None:
        """Choose the httpx client.

        Args:
            client: The client to send through, which the caller configures and closes, such as one with a proxy.
                None creates one on entering, configured by `tls`, which ignores the proxy environment variables
                such as `HTTP_PROXY`.
            tls: The TLS settings of the client to create, or None for the defaults of httpx.

        Raises:
            ValueError: Both `client` and `tls` are given.
        """
        if client is not None and tls is not None:
            raise ValueError("Configure TLS on the httpx client that is passed, not with tls")

        self._given = client
        self._client = client
        self._verify = True if tls is None else tls.ssl_context
        self._extensions = {} if tls is None or tls.server_name is None else {"sni_hostname": tls.server_name}
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        if self._client is not None:
            return self

        async with AsyncExitStack() as stack:
            client = await stack.enter_async_context(httpx.AsyncClient(verify=self._verify, trust_env=False))
            self._stack = stack.pop_all()
        self._client = client
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self._stack.aclose()
        self._client = self._given

    async def send(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        form: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float,
    ) -> HttpResponse:
        """Send one request; see `HttpTransport.send`.

        Raises:
            UnavailableError: The server could not be reached or did not answer in time.
            RuntimeError: The transport was not entered and was given no client.
        """
        if self._client is None:
            raise RuntimeError("HttpxTransport sends only inside its async with block")

        try:
            with anyio.fail_after(timeout):
                response = await self._client.request(
                    method, url, params=params, data=form, headers=headers, timeout=timeout, extensions=self._extensions
                )
        except (httpx.HTTPError, TimeoutError) as exc:
            origin = _origin(url)
            _logger.debug("%s request to %s failed: %r", method, origin, exc)
            raise UnavailableError(f"{method} request to {origin} failed: {type(exc).__name__}") from exc
        return HttpResponse(response.status_code, response.content)


def _origin(url: str) -> str:
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc.rpartition('@')[2]}"
