"""The arguments of the clients: ConnectionArgs, ClientArgs, and Settings, their validated form."""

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
    """The arguments that every client takes: how to reach the servers.

    `LockClient` takes only these. `McpRegistryClient` and `PromptClient` also take a `namespace`. `ConfigClient`
    and `NamingClient` take `ClientArgs`.

    Creating a client only checks the arguments. The client connects when you enter its `with` or `async with`
    block.

    Attributes:
        servers: The servers, as `host[:port]` strings (the default port is 8848) or a ServerSource such as
            `AddressServer`.
        auth: The credentials, such as `PasswordAuth`. None (the default) if the servers need none.
        tls: TLS settings for gRPC, and for the login calls unless you pass `http`. None (the default) means
            plaintext.
        http_scheme: `http` or `https` for the login calls. None (the default) means `https` if `tls` is given, else
            `http`. Set it when only one of gRPC and HTTP uses TLS.
        timeout: Seconds to wait for a connection when you enter the client. It also limits each request, including
            its retries. The default is 3.0.
        backoff: The delays between failed rounds of connection attempts, between retries of background work, and
            between tries of a request while the server is busy.
        http: The transport for the login calls. You must keep it open while the client is open. None (the default)
            means that the client creates an `HttpxTransport` if `auth` is given. That one ignores the proxy
            environment variables, so pass your own transport to use a proxy.
        grpc_port_offset: Added to the port of a server to get its gRPC port. The default is 1000. It may be
            negative.
        context_path: The path prefix of the Nacos web application: empty, or starting with `/`. The default is
            `/nacos`.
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
    """The arguments of `ConfigClient` and `NamingClient`: `ConnectionArgs`, a namespace and a storage.

    Attributes:
        namespace: The namespace id, with letters, digits and `_-.:` only. Empty (the default) means the public
            namespace.
        storage: Where to save snapshots and read failover data, such as `FileStorage`. None (the default) means no
            snapshots and no failover data.
    """

    namespace: NotRequired[str]
    storage: NotRequired[Storage | None]


class _Addresses(msgspec.Struct, frozen=True):
    servers: list[str]


class Settings(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The validated ClientArgs with defaults filled in; ClientArgs and ConnectionArgs document the attributes."""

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
    def from_connection_args(cls, namespace: str = "", /, **kwargs: Unpack[ConnectionArgs]) -> Self:
        """Validate the arguments of a client that takes `ConnectionArgs`, with or without a namespace.

        Args:
            namespace: The namespace, for a client that takes one.
            **kwargs: The other arguments of the constructor.

        Raises:
            ValueError: As in `from_args`. `namespace` and `storage` are unknown arguments in `kwargs`.
        """
        unknown = sorted(kwargs.keys() - ConnectionArgs.__required_keys__ - ConnectionArgs.__optional_keys__)
        if unknown:
            raise ValueError(f"Object contains unknown field `{unknown[0]}`")
        return cls.from_args(namespace=namespace, **kwargs)
