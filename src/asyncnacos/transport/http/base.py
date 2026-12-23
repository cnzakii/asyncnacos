"""HttpTransport, the interface for HTTP calls, and HttpResponse, their result."""

from collections.abc import Mapping
from typing import Protocol, runtime_checkable

import msgspec

__all__ = ["REFUSED", "HttpResponse", "HttpTransport"]

REFUSED = frozenset({401, 403})
"""The HTTP statuses with which a server refuses the credentials or the permission of a request."""


class HttpResponse(msgspec.Struct, frozen=True):
    """The answer to an HTTP request.

    Attributes:
        status: The HTTP status code.
        body: The body, undecoded.
    """

    status: int
    body: bytes


@runtime_checkable
class HttpTransport(Protocol):
    """Sends the few HTTP requests the client makes: the login and the address server."""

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
        """Send one request and read the whole answer.

        Args:
            method: The HTTP method.
            url: The absolute URL, without the query parameters of `params`.
            params: Query parameters.
            form: Fields of a URL-encoded form body.
            headers: Extra request headers.
            timeout: Seconds for the whole request.

        Returns:
            The answer, whatever its status.

        Raises:
            UnavailableError: The server could not be reached or did not answer in time. The message contains only
                the scheme, host and port. It never contains the path or the query, because they may carry
                credentials.
        """
        ...
