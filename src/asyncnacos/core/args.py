"""ConnectionArgs, the arguments every client takes, ClientArgs, which adds those of the clients that keep data of
a namespace, and Settings, their validated form."""

import sys
from collections.abc import Sequence
from typing import Annotated, Any, Literal, NotRequired, Self, TypedDict

import msgspec

from asyncnacos.auth.base import AuthProvider
from asyncnacos.storage.base import Storage
from asyncnacos.transport.http.base import HttpTransport
from asyncnacos.transport.servers.base import ServerSource
from asyncnacos.transport.servers.static import StaticServers
from asyncnacos.transport.tls import TLS
from asyncnacos.utils.backoff import Backoff

if sys.version_info >= (3, 12):
    from typing import Unpack
else:
    from typing_extensions import Unpack

__all__ = ["ClientArgs", "ConnectionArgs", "Settings", "Unpack"]

_NAME = r"\A[\w.:-]*\Z"
_CONTEXT_PATH = r"\A(/[^/?#\s]+)*\Z"


class ConnectionArgs(TypedDict):
    """The keyword arguments that every client takes, and all that `LockClient` takes: how to reach the servers.

    Constructing a client only validates them; nothing connects until the client is entered.

    Attributes:
        servers: Where the client learns the servers: a ServerSource such as `AddressServer`, or `host[:port]`
            strings, whose default port is 8848.
        auth: The credentials of the requests, such as `PasswordAuth`, or None (the default) when the servers need
            none.
        tls: TLS settings of the gRPC channels and of the `HttpxTransport` the client creates, or None (the default)
            for plaintext gRPC.
        http_scheme: `http` or `https`, the scheme of the login calls; None (the default) takes
            `https` when `tls` is given and `http` otherwise. Set it when the HTTP port and the gRPC port differ in
            TLS, such as TLS on gRPC beside plaintext HTTP on 8848.
        timeout: Seconds that entering waits for the first connection, and the time limit of each request,
            retries included; 3.0 by default.
        backoff: The delays between rounds of failed connection attempts and between retries of background work.
        http: The transport of the login calls, which the caller keeps open around the client; None (the default)
            creates an `HttpxTransport` while the client is open, when `auth` is given, which ignores the proxy
            environment variables; pass a transport configured with a proxy to use one.
        grpc_port_offset: Added to the port of a server address to get its gRPC port; 1000 by default. It may be
            negative, as behind a port mapping that gives gRPC the lower port.
        context_path: The path prefix of the Nacos web application, empty or starting with `/`; `/nacos` by
            default.
    """

    servers: ServerSource | Sequence[str]
    auth: NotRequired[AuthProvider | None]
    tls: NotRequired[TLS | None]
    http_scheme: NotRequired[Literal["http", "https"] | None]
    timeout: NotRequired[float]
    backoff: NotRequired[Backoff]
    http: NotRequired[HttpTransport | None]
    grpc_port_offset: NotRequired[int]
    context_path: NotRequired[str]


class ClientArgs(ConnectionArgs):
    """The keyword arguments that `ConfigClient` and `NamingClient` share: those of `ConnectionArgs`, and where
    their data lives on the server and on this machine.

    Attributes:
        namespace: The namespace id, empty for the public one; letters, digits and `_-.:` only.
        storage: Where snapshots of server data are saved and failover data is read, such as `FileStorage`, or None
            (the default) to keep none.
    """

    namespace: NotRequired[str]
    storage: NotRequired[Storage | None]


class _Addresses(msgspec.Struct, frozen=True):
    servers: list[str]


class Settings(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """ClientArgs after validation, with the defaults filled in; see it and ConnectionArgs for each attribute."""

    servers: ServerSource
    namespace: Annotated[str, msgspec.Meta(pattern=_NAME)] = ""
    auth: AuthProvider | None = None
    tls: TLS | None = None
    http_scheme: Literal["http", "https"] | None = None
    timeout: Annotated[float, msgspec.Meta(gt=0)] = 3.0
    backoff: Backoff = Backoff()
    storage: Storage | None = None
    http: HttpTransport | None = None
    grpc_port_offset: Annotated[int, msgspec.Meta(ge=-65535, le=65535)] = 1000
    context_path: Annotated[str, msgspec.Meta(pattern=_CONTEXT_PATH)] = "/nacos"

    @classmethod
    def from_args(cls, **kwargs: Unpack[ClientArgs]) -> Self:
        """Validate the arguments of a client constructor.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range; the message names it.
        """
        arguments: dict[str, Any] = dict(kwargs)
        servers = arguments.get("servers")
        if servers is not None and not isinstance(servers, ServerSource):
            arguments["servers"] = StaticServers(msgspec.convert({"servers": servers}, _Addresses).servers)
        return msgspec.convert(arguments, cls)

    @classmethod
    def from_connection_args(cls, **kwargs: Unpack[ConnectionArgs]) -> Self:
        """Validate the arguments of the constructor of a client that takes `ConnectionArgs` alone.

        Raises:
            ValueError: As `from_args` raises; `namespace` and `storage` are unknown arguments here.
        """
        unknown = sorted(kwargs.keys() - ConnectionArgs.__required_keys__ - ConnectionArgs.__optional_keys__)
        if unknown:
            raise ValueError(f"Object contains unknown field `{unknown[0]}`")
        return cls.from_args(**kwargs)
