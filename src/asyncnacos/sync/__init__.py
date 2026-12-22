"""The blocking API: clients that run the async ones on an event loop in a thread of their own.

Each client takes the arguments of its async counterpart and is used with `with`. Each method blocks until the
async one returns, and each iterator is a plain one. The models come from `asyncnacos.config`, `asyncnacos.naming`,
`asyncnacos.lock` and `asyncnacos.ai`. An `http` transport passed to a client runs on the client's event loop, so it
must not hold an `httpx.AsyncClient` made on another loop; leave `http` out to have the client make its own.

Ctrl+C in the main thread while a call or an iteration waits cancels what it waits for, then raises
KeyboardInterrupt once the wait has ended, as `asyncio.run` does; a second Ctrl+C raises it at once. What a `with`
statement was entering, such as a lock that the server granted meanwhile, is left again first. A SIGINT handler
that the application installed itself stays in charge.
"""

from .config import SyncConfigClient
from .lock import SyncLease, SyncLockClient
from .mcp import SyncMcpRegistryClient
from .naming import SyncNamingClient
from .prompt import SyncPromptClient

__all__ = [
    "SyncConfigClient",
    "SyncLease",
    "SyncLockClient",
    "SyncMcpRegistryClient",
    "SyncNamingClient",
    "SyncPromptClient",
]
