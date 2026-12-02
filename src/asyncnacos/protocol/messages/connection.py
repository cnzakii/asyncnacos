"""Messages of the connection lifecycle: server check, setup, health check, reset and client detection."""

import msgspec

from .base import Request, Response

__all__ = [
    "ClientDetectionRequest",
    "ClientDetectionResponse",
    "ConnectResetRequest",
    "ConnectResetResponse",
    "ConnectionSetupRequest",
    "ErrorResponse",
    "HealthCheckRequest",
    "HealthCheckResponse",
    "ServerCheckRequest",
    "ServerCheckResponse",
    "SetupAckRequest",
    "SetupAckResponse",
]


class ErrorResponse(Response, frozen=True):
    """The answer to a request that failed before a handler produced a response."""


class ServerCheckResponse(Response, frozen=True):
    """The answer to a ServerCheckRequest.

    Attributes:
        connection_id: The id the server gave the connection.
        support_ability_negotiation: Whether the server sends a SetupAckRequest after the setup.
    """

    connection_id: str | None = None
    support_ability_negotiation: bool = False


class ServerCheckRequest(Request[ServerCheckResponse], frozen=True):
    """Asks a server for its connection id before the stream opens."""


class ConnectionSetupRequest(Request[Response], frozen=True):
    """The first message on the stream, which describes the client; the server never answers it.

    Attributes:
        client_version: The version of the client.
        tenant: The namespace id.
        labels: Labels of the connection, such as `module`.
        ability_table: The abilities the client declares.
    """

    client_version: str | None = None
    tenant: str | None = None
    labels: dict[str, str] = msgspec.field(default_factory=dict)
    ability_table: dict[str, bool] | None = None


class SetupAckResponse(Response, frozen=True):
    """The answer to a SetupAckRequest, which the client never sends."""


class SetupAckRequest(Request[SetupAckResponse], frozen=True):
    """Pushed by the server after the setup, with the abilities it has.

    Attributes:
        ability_table: The abilities of the server.
    """

    ability_table: dict[str, bool] | None = None


class HealthCheckResponse(Response, frozen=True):
    """The answer to a HealthCheckRequest."""


class HealthCheckRequest(Request[HealthCheckResponse], frozen=True):
    """Checks that the connection is alive."""


class ConnectResetResponse(Response, frozen=True):
    """The answer to a ConnectResetRequest."""


class ConnectResetRequest(Request[ConnectResetResponse], frozen=True):
    """Pushed by the server to ask the client to reconnect.

    Attributes:
        server_ip: The server to connect to, or None to choose one.
        server_port: The port of that server, as the string the server sends.
        connection_id: The id of the connection to reset.
    """

    server_ip: str | None = None
    server_port: str | None = None
    connection_id: str | None = None


class ClientDetectionResponse(Response, frozen=True):
    """The answer to a ClientDetectionRequest."""


class ClientDetectionRequest(Request[ClientDetectionResponse], frozen=True):
    """Pushed by the server to check that the client still answers."""
