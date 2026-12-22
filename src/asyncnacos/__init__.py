"""An async-first client for Nacos 2.x and 3.x.

Each service has a client in its own package: `asyncnacos.config.ConfigClient` for configurations,
`asyncnacos.naming.NamingClient` for service discovery, `asyncnacos.lock.LockClient` for distributed locks and
`asyncnacos.ai.McpRegistryClient` and `asyncnacos.ai.PromptClient` for the MCP and Prompt registries.
`asyncnacos.sync` holds their blocking counterparts. This package exports what the clients share: their arguments
(`ConnectionArgs`, and `ClientArgs` for the first two), server sources, authentication, the HTTP transport, local
storage, TLS, the backoff policy and the exceptions.
"""

from .auth import AccessKeyAuth, AuthProvider, PasswordAuth
from .core.args import ClientArgs, ConnectionArgs
from .exceptions import (
    AuthError,
    ConflictError,
    LockLostError,
    NacosError,
    ProtocolError,
    ServerError,
    UnansweredError,
    UnavailableError,
    UnsupportedError,
)
from .protocol import Resource
from .storage import FileStorage, Storage, StorageKey
from .transport.address import Address
from .transport.http import HttpResponse, HttpTransport, HttpxTransport
from .transport.rpc import Signer
from .transport.servers import AddressServer, ServerSource, StaticServers
from .transport.tls import TLS
from .utils.backoff import Backoff

__version__ = "0.1.1"

__all__ = [
    "TLS",
    "AccessKeyAuth",
    "Address",
    "AddressServer",
    "AuthError",
    "AuthProvider",
    "Backoff",
    "ClientArgs",
    "ConflictError",
    "ConnectionArgs",
    "FileStorage",
    "HttpResponse",
    "HttpTransport",
    "HttpxTransport",
    "LockLostError",
    "NacosError",
    "PasswordAuth",
    "ProtocolError",
    "Resource",
    "ServerError",
    "ServerSource",
    "Signer",
    "StaticServers",
    "Storage",
    "StorageKey",
    "UnansweredError",
    "UnavailableError",
    "UnsupportedError",
    "__version__",
]
