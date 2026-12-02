"""FakeHttp: an HttpTransport that answers with a function of the request and records every request."""

from collections.abc import Callable, Mapping
from contextlib import aclosing

import anyio
import msgspec

from asyncnacos.exceptions import UnavailableError
from asyncnacos.transport.http import HttpResponse
from asyncnacos.utils.latest import Latest

__all__ = ["FakeHttp", "HttpCall", "reply"]


class HttpCall(msgspec.Struct, frozen=True, kw_only=True):
    """A request the fake received.

    Attributes:
        method: The HTTP method.
        url: The URL, without the query parameters.
        params: The query parameters.
        form: The form fields.
        headers: The extra headers.
    """

    method: str
    url: str
    params: dict[str, str]
    form: dict[str, str]
    headers: dict[str, str]


def reply(status: int = 200, body: bytes | str = b"") -> HttpResponse:
    """Build an HttpResponse, encoding a text body as UTF-8."""
    return HttpResponse(status, body.encode() if isinstance(body, str) else body)


class FakeHttp:
    """An HttpTransport whose answers a test scripts.

    Attributes:
        calls: Every request received, in order.
    """

    def __init__(self, answer: Callable[[HttpCall], HttpResponse | UnavailableError]) -> None:
        """Answer each request with `answer(call)`, raising it when it is an UnavailableError."""
        self._answer = answer
        self._count: Latest[int] = Latest(0)
        self.calls: list[HttpCall] = []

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
        """Record the request and answer it."""
        call = HttpCall(
            method=method, url=url, params=dict(params or {}), form=dict(form or {}), headers=dict(headers or {})
        )
        self.calls.append(call)
        self._count.publish(len(self.calls))
        result = self._answer(call)
        if isinstance(result, UnavailableError):
            raise result
        return result

    async def received(self, count: int, *, timeout: float = 5.0) -> None:
        """Wait until `count` requests have been received in total."""
        with anyio.fail_after(timeout):
            async with aclosing(aiter(self._count)) as counts:
                async for received in counts:
                    if received >= count:
                        return
