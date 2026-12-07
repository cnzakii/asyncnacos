"""SyncConfigClient, the blocking client of the Nacos configuration service."""

from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager
from types import TracebackType
from typing import Self

from asyncnacos import config
from asyncnacos.config import DEFAULT_GROUP, ConfigFilter, ConfigItem, ConfigKeyEvent
from asyncnacos.core.args import ClientArgs, Unpack

from .portal import Portal

__all__ = ["SyncConfigClient"]


class SyncConfigClient:
    """A blocking client of the Nacos configuration service, open while its `with` block runs.

    It runs an `asyncnacos.config.ConfigClient` on an event loop in a thread of its own, which entering starts and
    leaving stops; see that class for what entering and leaving do, and its methods for what these do. Each
    method blocks until its async counterpart returns. The methods may be called from several threads at once;
    called outside the block, or from a thread that runs an event loop, they raise RuntimeError.
    """

    def __init__(
        self,
        *,
        filters: Sequence[ConfigFilter] = (),
        app_name: str | None = None,
        **kwargs: Unpack[ClientArgs],
    ) -> None:
        """Validate the arguments; nothing starts until the client is entered.

        Args:
            filters: Applied in order to what is published, and in reverse order to what is read.
            app_name: The name of the application; see `asyncnacos.config.ConfigClient`.
            **kwargs: The arguments every client takes; see `ClientArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range.
        """
        self._client = config.ConfigClient(filters=filters, app_name=app_name, **kwargs)
        self._portal = Portal(self._client, name="SyncConfigClient")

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

    def get(self, data_id: str, *, group: str = DEFAULT_GROUP) -> ConfigItem | None:
        """Read a configuration, or return None when it does not exist; see `asyncnacos.config.ConfigClient.get`."""
        return self._portal.call(self._client.get, data_id, group=group)

    def publish(
        self,
        data_id: str,
        content: str,
        *,
        group: str = DEFAULT_GROUP,
        type: str | None = None,
        cas_md5: str | None = None,
    ) -> None:
        """Create or replace a configuration; see `asyncnacos.config.ConfigClient.publish`.

        As there, a publish with `cas_md5` that raises UnavailableError may have been written all the same.
        """
        self._portal.call(self._client.publish, data_id, content, group=group, type=type, cas_md5=cas_md5)

    def remove(self, data_id: str, *, group: str = DEFAULT_GROUP) -> None:
        """Delete a configuration; see `asyncnacos.config.ConfigClient.remove`."""
        self._portal.call(self._client.remove, data_id, group=group)

    def watch(self, data_id: str, *, group: str = DEFAULT_GROUP) -> AbstractContextManager[Iterator[ConfigItem | None]]:
        """Follow a configuration while the context is open; see `asyncnacos.config.ConfigClient.watch`.

        The context yields a plain iterator. The iteration ends when the client closes.
        """
        return self._portal.iterate(self._client.watch, data_id, group=group)

    def fuzzy_watch(
        self, data_id_pattern: str, *, group_pattern: str = "*"
    ) -> AbstractContextManager[Iterator[ConfigKeyEvent]]:
        """Follow which configurations match the patterns; see `asyncnacos.config.ConfigClient.fuzzy_watch`.

        The context yields a plain iterator. The iteration ends when the client closes.
        """
        return self._portal.iterate(self._client.fuzzy_watch, data_id_pattern, group_pattern=group_pattern)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"
