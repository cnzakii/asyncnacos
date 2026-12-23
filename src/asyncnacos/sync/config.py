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
    """The blocking version of `asyncnacos.config.ConfigClient`, which documents the methods.

    The client works only inside its `with` block. Methods raise RuntimeError outside it, or in a thread that runs
    an event loop. Several threads can use the client at once.
    """

    def __init__(
        self,
        *,
        filters: Sequence[ConfigFilter] = (),
        app_name: str | None = None,
        **kwargs: Unpack[ClientArgs],
    ) -> None:
        """Check the arguments, which are those of `asyncnacos.config.ConfigClient`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._client = config.ConfigClient(filters=filters, app_name=app_name, **kwargs)
        self._portal = Portal(self._client, name="SyncConfigClient")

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

    def get(self, data_id: str, *, group: str = DEFAULT_GROUP) -> ConfigItem | None:
        """Read a configuration, or return None if it does not exist; see `asyncnacos.config.ConfigClient.get`."""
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
        """Create or replace a configuration; see `asyncnacos.config.ConfigClient.publish`."""
        self._portal.call(self._client.publish, data_id, content, group=group, type=type, cas_md5=cas_md5)

    def remove(self, data_id: str, *, group: str = DEFAULT_GROUP) -> None:
        """Delete a configuration; see `asyncnacos.config.ConfigClient.remove`."""
        self._portal.call(self._client.remove, data_id, group=group)

    def watch(self, data_id: str, *, group: str = DEFAULT_GROUP) -> AbstractContextManager[Iterator[ConfigItem | None]]:
        """Follow a configuration while the block runs; see `asyncnacos.config.ConfigClient.watch`."""
        return self._portal.iterate(self._client.watch, data_id, group=group)

    def fuzzy_watch(
        self, data_id_pattern: str, *, group_pattern: str = "*"
    ) -> AbstractContextManager[Iterator[ConfigKeyEvent]]:
        """Follow which configurations match a pattern; see `asyncnacos.config.ConfigClient.fuzzy_watch`."""
        return self._portal.iterate(self._client.fuzzy_watch, data_id_pattern, group_pattern=group_pattern)

    def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return self._portal.call(self._client.is_healthy)

    def __repr__(self) -> str:
        return f"Sync{self._client!r}"
