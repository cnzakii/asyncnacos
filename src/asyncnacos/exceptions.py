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
    """A Nacos operation failed.

    Attributes:
        message: What failed, in words.
        code: The Nacos error code the server answered with, or None when the server sent none.
        status: The HTTP status of a failed HTTP call, or None for a gRPC call or a failure in the client.
    """

    def __init__(self, message: str, *, code: int | None = None, status: int | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.status = status

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.message!r}, code={self.code!r}, status={self.status!r})"


class AuthError(NacosError):
    """Login failed, or the server refused the credentials or the permission of a request."""


class ConflictError(NacosError):
    """What an operation relied on does not hold: a compare-and-swap publish found other content, a lease was lost,
    or the version of an MCP server to publish exists already."""


class LockLostError(ConflictError):
    """A lease was lost before its block ended; the server may have given the lock to another owner."""


class UnavailableError(NacosError):
    """No server took the request: none was connected within the timeout, the server list could not be obtained, or
    the client closed. Raised as itself, it means that the server did nothing; its subclass UnansweredError means
    that the outcome is unknown."""


class UnansweredError(UnavailableError):
    """A request was sent and no answer came, by a timeout or a lost connection: the server may have handled it."""


class UnsupportedError(NacosError):
    """The connected server lacks the ability an operation needs."""


class ServerError(NacosError):
    """The server answered a request with a failure."""


class ProtocolError(NacosError):
    """The server sent bytes or a message the client cannot decode."""
