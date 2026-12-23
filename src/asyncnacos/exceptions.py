"""The exceptions the client raises: NacosError and its subclasses."""

__all__ = [
    "AuthError",
    "ConflictError",
    "LockLostError",
    "NacosError",
    "ProtocolError",
    "ServerError",
    "UnansweredError",
    "UnavailableError",
    "UnsupportedError",
]


class NacosError(Exception):
    """A Nacos operation failed. This is the base class of all exceptions in this module.

    Attributes:
        message: A description of the failure.
        code: The Nacos error code from the server, or None if the server sent none.
        status: The HTTP status of a failed HTTP call. None for a gRPC call or a failure in the client.
    """

    def __init__(self, message: str, *, code: int | None = None, status: int | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.status = status

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.message!r}, code={self.code!r}, status={self.status!r})"


class AuthError(NacosError):
    """The server refused the login, or refused permission for a request."""


class ConflictError(NacosError):
    """Something the operation relied on is no longer true.

    For example: a compare-and-swap publish found other content, a lease was lost, or the MCP server version to
    publish already exists.
    """


class LockLostError(ConflictError):
    """A lease was lost before its block ended. The server may have given the lock to another owner."""


class UnavailableError(NacosError):
    """No server handled the request, so nothing changed on the server.

    For example, no server was connected within the timeout, the server list could not be obtained, or the client
    closed.

    The subclass UnansweredError is different: it means that the outcome is unknown.
    """


class UnansweredError(UnavailableError):
    """The request was sent, but no answer came because of a timeout or a lost connection.

    The outcome is unknown: the server may have handled the request.
    """


class UnsupportedError(NacosError):
    """The connected server does not support the operation."""


class ServerError(NacosError):
    """The server answered a request with a failure."""


class ProtocolError(NacosError):
    """The server sent bytes or a message the client cannot decode."""
