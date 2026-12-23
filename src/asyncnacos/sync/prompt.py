"""SyncPromptClient, the blocking client of the Prompt registry of Nacos."""

from collections.abc import Iterator
from contextlib import AbstractContextManager
from types import TracebackType
from typing import Self

from asyncnacos import ai
from asyncnacos.ai import Prompt
from asyncnacos.core.args import ConnectionArgs, Unpack

from .portal import Portal

__all__ = ["SyncPromptClient"]


class SyncPromptClient:
    """The blocking version of `asyncnacos.ai.PromptClient`, which documents the methods.

    The client works only inside its `with` block. Methods raise RuntimeError outside it, or in a thread that runs
    an event loop. Several threads can use the client at once.
    """

    def __init__(self, *, namespace: str = "", **kwargs: Unpack[ConnectionArgs]) -> None:
        """Check the arguments, which are those of `asyncnacos.ai.PromptClient`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._client = ai.PromptClient(namespace=namespace, **kwargs)
        self._portal = Portal(self._client, name="SyncPromptClient")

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

    def get(self, key: str, *, version: str | None = None, label: str | None = None) -> Prompt | None:
        """Read a prompt, or return None if there is none to read; see `asyncnacos.ai.PromptClient.get`."""
        return self._portal.call(self._client.get, key, version=version, label=label)

    def subscribe(
        self, key: str, *, version: str | None = None, label: str | None = None
    ) -> AbstractContextManager[Iterator[Prompt | None]]:
        """Follow a prompt while the block runs; see `asyncnacos.ai.PromptClient.subscribe`."""
        return self._portal.iterate(self._client.subscribe, key, version=version, label=label)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"
