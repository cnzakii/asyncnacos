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
    """A blocking read-only client of the Prompt registry of Nacos, open while its `with` block runs.

    It runs an `asyncnacos.ai.PromptClient` on an event loop in a thread of its own, which entering starts and
    leaving stops; see that class and its methods for what they do. Each method blocks until its async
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
        self._client = ai.PromptClient(namespace=namespace, **kwargs)
        self._portal = Portal(self._client, name="SyncPromptClient")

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

    def get(self, key: str, *, version: str | None = None, label: str | None = None) -> Prompt | None:
        """Return a version of a prompt, or None when there is none to read.

        See `asyncnacos.ai.PromptClient.get`.
        """
        return self._portal.call(self._client.get, key, version=version, label=label)

    def subscribe(
        self, key: str, *, version: str | None = None, label: str | None = None
    ) -> AbstractContextManager[Iterator[Prompt | None]]:
        """Follow a version of a prompt while the context is open.

        See `asyncnacos.ai.PromptClient.subscribe`. The context yields a plain iterator. The iteration ends
        when the client closes.
        """
        return self._portal.iterate(self._client.subscribe, key, version=version, label=label)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"
