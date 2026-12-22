"""SyncMcpRegistryClient, the blocking client of the MCP registry of Nacos."""

from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from types import TracebackType
from typing import Any, Literal, Self

from asyncnacos import ai
from asyncnacos.ai import McpServerInfo
from asyncnacos.core.args import ConnectionArgs, Unpack

from .portal import Portal

__all__ = ["SyncMcpRegistryClient"]


class SyncMcpRegistryClient:
    """A blocking client of the MCP registry of Nacos, open while its `with` block runs.

    It runs an `asyncnacos.ai.McpRegistryClient` on an event loop in a thread of its own, which entering starts
    and leaving stops; see that class and its methods for what they do. Each method blocks until its async
    counterpart returns. The methods may be called from several threads at once. Called outside the block, or
    from a thread that runs an event loop, they raise RuntimeError.
    """

    def __init__(self, *, namespace: str = "", **kwargs: Unpack[ConnectionArgs]) -> None:
        """Validate the arguments; nothing starts until the client is entered.

        Args:
            namespace: The namespace id, empty (the default) for the public one.
            **kwargs: The arguments every client takes; see `ConnectionArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range.
        """
        self._client = ai.McpRegistryClient(namespace=namespace, **kwargs)
        self._portal = Portal(self._client, name="SyncMcpRegistryClient")

    def __enter__(self) -> Self:
        """Start the event loop thread, connect and start the background work.

        Raises:
            UnavailableError: No server was ready within the timeout.
            AuthError: The server refused the credentials.
            ServerError: The login failed otherwise.
            RuntimeError: The client is open already, or the calling thread runs an event loop.
        """
        self._portal.__enter__()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self._portal.__exit__(exc_type, exc, traceback)

    def get(self, name: str, *, version: str | None = None) -> McpServerInfo | None:
        """Return an MCP server, or None when it does not exist; see `asyncnacos.ai.McpRegistryClient.get`."""
        return self._portal.call(self._client.get, name, version=version)

    def publish(
        self,
        name: str,
        *,
        version: str,
        description: str = "",
        tools: Sequence[Mapping[str, Any]] = (),
        path: str = "/mcp",
        transport: Literal["streamable-http", "sse"] = "streamable-http",
        latest: bool = False,
    ) -> None:
        """Publish the definition of a new version of an MCP server.

        See `asyncnacos.ai.McpRegistryClient.publish`.
        """
        self._portal.call(
            self._client.publish,
            name,
            version=version,
            description=description,
            tools=tools,
            path=path,
            transport=transport,
            latest=latest,
        )

    def register(self, name: str, ip: str, port: int, *, version: str) -> AbstractContextManager[None]:
        """Keep the address of a process that serves an MCP server registered while the context is open.

        See `asyncnacos.ai.McpRegistryClient.register`.
        """
        return self._portal.enter(self._client.register, name, ip, port, version=version)

    def subscribe(
        self, name: str, *, version: str | None = None
    ) -> AbstractContextManager[Iterator[McpServerInfo | None]]:
        """Follow an MCP server while the context is open.

        See `asyncnacos.ai.McpRegistryClient.subscribe`. The context yields a plain iterator. The iteration ends
        when the client closes.
        """
        return self._portal.iterate(self._client.subscribe, name, version=version)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"
