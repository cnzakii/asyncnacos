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
    """The blocking version of `asyncnacos.ai.McpRegistryClient`, which documents the methods.

    The client works only inside its `with` block. Methods raise RuntimeError outside it, or in a thread that runs
    an event loop. Several threads can use the client at once.
    """

    def __init__(self, *, namespace: str = "", **kwargs: Unpack[ConnectionArgs]) -> None:
        """Check the arguments, which are those of `asyncnacos.ai.McpRegistryClient`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._client = ai.McpRegistryClient(namespace=namespace, **kwargs)
        self._portal = Portal(self._client, name="SyncMcpRegistryClient")

    def __enter__(self) -> Self:
        """Start the event loop thread and connect to a server, within the timeout.

        Raises:
            RuntimeError: The client is already open, or the calling thread runs an event loop.
        """
        self._portal.__enter__()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self._portal.__exit__(exc_type, exc, traceback)

    def get(self, name: str, *, version: str | None = None) -> McpServerInfo | None:
        """Return an MCP server, or None if it does not exist; see `asyncnacos.ai.McpRegistryClient.get`."""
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
        """Publish a new version of an MCP server; see `asyncnacos.ai.McpRegistryClient.publish`."""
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
        """Register the address of a process while the block runs; see `asyncnacos.ai.McpRegistryClient.register`."""
        return self._portal.enter(self._client.register, name, ip, port, version=version)

    def subscribe(
        self, name: str, *, version: str | None = None
    ) -> AbstractContextManager[Iterator[McpServerInfo | None]]:
        """Follow an MCP server while the block runs; see `asyncnacos.ai.McpRegistryClient.subscribe`."""
        return self._portal.iterate(self._client.subscribe, name, version=version)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"
