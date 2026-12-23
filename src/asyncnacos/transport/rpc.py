"""The seam between the services and the gRPC transport: Rpc, Session, Signer and PushHandler."""

from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from typing import Any, Protocol, TypeVar

from asyncnacos.exceptions import AuthError, ProtocolError, ServerError, UnavailableError, UnsupportedError
from asyncnacos.protocol import Request, Resource, Response

__all__ = ["PushHandler", "Rpc", "Session", "Signer", "check_response"]

R = TypeVar("R", bound=Response)

PushHandler = Callable[[Request[Any]], Awaitable[Response | None]]
"""Answers a request the server pushes; None sends no answer.

It runs while the next push waits, so it only updates memory and never awaits I/O. An exception is logged and
answered with an error response.
"""

_NO_RIGHT = 403
# alibaba/nacos@3.3.1:core/src/main/java/com/alibaba/nacos/core/remote/grpc/GrpcRequestAcceptor.java:124
_NO_HANDLER = 302


class Session(Protocol):
    """One ready connection to a server, from its handshake until it closes."""

    @property
    def id(self) -> str:
        """The id the server gave the connection."""
        ...

    @property
    def abilities(self) -> Mapping[str, bool]:
        """The abilities of the server; empty for a server that does not negotiate them."""
        ...

    async def wait_closed(self) -> None:
        """Return once the connection has closed, for whatever reason."""
        ...


class Signer(Protocol):
    """Adds credentials to requests."""

    def headers(self, resource: Resource) -> Mapping[str, str]:
        """Return the headers of one request on `resource`; their values are never logged."""
        ...

    def refresh(self) -> None:
        """Renew the credentials soon, because a server refused them; never waits.

        A signer whose credentials cannot go stale does nothing, and one may ignore calls that come too often.
        """
        ...


class Rpc(Protocol):
    """The requests of one service module and the sessions that carry them."""

    async def request(
        self,
        message: Request[R],
        *,
        resource: Resource,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        session: Session | None = None,
        idempotent: bool = True,
    ) -> R:
        """Send a request, signed for `resource`, and return its successful response.

        Without `session`, the request waits for a session and is sent again, all within the timeout, when the
        transport fails, when the server no longer knows the connection, which is replaced first, and when the
        server answers that it is busy, with one of the `busy_codes` of the response, after each delay of the
        backoff in turn. Neither a server that no longer knows the connection nor a busy one has handled the
        request, but one that the transport failed on may have, so a request that is not `idempotent` is not sent
        again after a transport failure. With `session`, the request goes on that session alone and is never sent
        again, so that a successful answer certainly came on it.

        The exception tells what became of the request, and every caller decides by it alone: an answer is
        returned; AuthError, UnsupportedError, ServerError and ProtocolError say that the server answered and refused;
        UnavailableError raised as itself says that the server did nothing; UnansweredError says that the outcome is
        unknown.

        Args:
            message: The request.
            resource: What the request acts on, for the signer.
            headers: Extra headers of the request, such as `notify` of a configuration query; a header of the
                signer replaces one of the same name.
            timeout: Seconds for the whole request, retries included; None uses the timeout of the transport.
            session: The session to send the request on, one that `sessions` yielded; None for any session.
            idempotent: Whether a server that handles the request twice ends as if it handled it once, with the
                same answer. False is for a request whose second handling fails or does harm, such as a
                compare-and-swap.

        Returns:
            The response, of the type the request names.

        Raises:
            AuthError: The server refused the permission (error code 403).
            UnsupportedError: The server knows no such request (error code 302).
            ServerError: The server answered with another failure; `code` holds its error code.
            UnavailableError: The server did nothing: no session was ready within the timeout, the transport is
                closed, or the server was still busy at the timeout. With `session`, at once when the server is
                busy, and when that session had closed or its server no longer knows it, which closes it: such a
                session is over.
            UnansweredError: The request was sent and its outcome is unknown: no answer came within the timeout,
                or the session closed before the answer. Without `idempotent`, at once when the transport failed
                after the request was sent.
            ProtocolError: The server answered with a message of another type.
        """
        ...

    def sessions(self) -> AsyncGenerator[Session]:
        """Iterate over the current session, if any, then each new one, until the transport closes.

        A session that has already closed is skipped. Close the generator, as with `contextlib.aclosing`, when
        leaving the iteration early.
        """
        ...

    async def abilities(self) -> Mapping[str, bool]:
        """Return the abilities of the server of a session, waiting for one if disconnected.

        Raises:
            UnavailableError: No session was ready within the timeout of the transport, or the transport is closed.
        """
        ...


def check_response(message: Request[R], response: Response) -> R:
    """Return `response` as the answer to `message`, or raise the failure it reports.

    Raises:
        AuthError: The error code is 403.
        UnsupportedError: The error code is 302: the server has no handler for the request.
        UnavailableError: The error code is one of the `busy_codes` of the response: the server did nothing.
        ServerError: The result code is not 200.
        ProtocolError: The response is a success of another type than the one `message` names.
    """
    if response.error_code == _NO_RIGHT:
        raise AuthError(response.message or "The server refused the permission", code=response.error_code)
    if response.error_code == _NO_HANDLER:
        raise UnsupportedError(
            f"The server does not support {type(message).__name__}: {response.message}", code=response.error_code
        )
    if not response.success and response.error_code in response.busy_codes:
        raise UnavailableError(
            response.message or f"{type(message).__name__} found the server busy", code=response.error_code
        )
    if not response.success:
        raise ServerError(response.message or f"{type(message).__name__} failed", code=response.error_code)
    if not isinstance(response, message.response_type):
        raise ProtocolError(f"{type(message).__name__} was answered with a {type(response).__name__}")
    return response
