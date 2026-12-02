"""AuthProvider, the contract of an authentication provider."""

from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Protocol, runtime_checkable

from asyncnacos.transport.address import Address
from asyncnacos.transport.http.base import HttpTransport
from asyncnacos.transport.rpc import Signer
from asyncnacos.utils.backoff import Backoff

__all__ = ["AuthProvider"]


@runtime_checkable
class AuthProvider(Protocol):
    """Credentials that a client attaches to its requests."""

    def login(
        self,
        http: HttpTransport,
        servers: Callable[[], Sequence[Address]],
        *,
        scheme: str,
        context_path: str,
        timeout: float,
        backoff: Backoff,
    ) -> AbstractAsyncContextManager[Signer]:
        """Hold the credentials of one client while the context is open.

        Entering obtains what the signer needs, such as a token, and raises if it cannot; whatever must be renewed
        is renewed in the background until the context exits, and sooner when the signer is asked to refresh.

        Args:
            http: The transport of the HTTP calls, such as a login.
            servers: Returns the current server list.
            scheme: `http` or `https`.
            context_path: The path prefix of the Nacos web application, such as `/nacos`.
            timeout: Seconds that each HTTP call may take.
            backoff: The delays between failed renewals.

        Yields:
            The signer of the requests.

        Raises:
            AuthError: The server refused the credentials.
            ServerError: A server answered with another failure and none accepted the credentials.
            UnavailableError: No server answered.
        """
        ...
