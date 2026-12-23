"""The blocking API: a blocking version of each async client.

Each client runs its async version on an event loop in a thread of its own, takes the same arguments and is used in
a `with` block. Iterators are plain iterators. Import the models from `asyncnacos.config`, `asyncnacos.naming`,
`asyncnacos.lock` and `asyncnacos.ai`.

An `http` transport that you pass runs on that event loop, so it must not hold an `httpx.AsyncClient` made on
another loop.

Ctrl+C in the main thread cancels the waiting call and raises KeyboardInterrupt once it has ended; a second Ctrl+C
raises it at once. If Ctrl+C arrives while a `with` statement is being entered, anything already obtained, such as a
lock, is released first. A SIGINT handler that your application installed stays in charge.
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
