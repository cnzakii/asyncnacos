"""An async-first client for Nacos 2.x and 3.x.

The service clients live in their packages: `asyncnacos.config.ConfigClient` for configurations,
`asyncnacos.naming.NamingClient` for service discovery and `asyncnacos.lock.LockClient` for distributed locks. This
package exports the names they share: `ConnectionArgs`, the arguments every client takes, `ClientArgs`, which adds
the namespace and the storage of the first two, server sources, authentication, the HTTP transport, local storage,
TLS, the backoff policy and the exceptions. `asyncnacos.sync` holds the blocking clients: `SyncConfigClient`,
`SyncNamingClient` and `SyncLockClient`.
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

__version__ = "0.0.0"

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
