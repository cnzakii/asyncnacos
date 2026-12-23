"""ConfigClient, the client of the Nacos configuration service, and Configs, its one-shot operations."""

from collections.abc import AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from functools import partial
from types import TracebackType
from typing import Any, Self

import msgspec

from asyncnacos.core.args import ClientArgs, Settings, Unpack
from asyncnacos.core.local import LocalData
from asyncnacos.core.remote import is_healthy, open_remote
from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import ConflictError, ServerError
from asyncnacos.protocol import Request, Resource, Response
from asyncnacos.protocol.messages.config import (
    ConfigChangeNotifyRequest,
    ConfigChangeNotifyResponse,
    ConfigFuzzyWatchChangeNotifyRequest,
    ConfigFuzzyWatchChangeNotifyResponse,
    ConfigFuzzyWatchSyncRequest,
    ConfigFuzzyWatchSyncResponse,
    ConfigPublishRequest,
    ConfigRemoveRequest,
)
from asyncnacos.transport.rpc import Rpc
from asyncnacos.utils.background import background
from asyncnacos.utils.single import SingleEntry

from .filters import ConfigFilter
from .fuzzy import FuzzyWatches
from .listen import Watches, failover_item, local_key, query, read
from .models import DEFAULT_GROUP, ConfigDraft, ConfigItem, ConfigKey, ConfigKeyEvent, ConfigPattern

__all__ = ["ConfigClient", "Configs"]

_DEFAULT_TYPE = "text"
# Every server version answers a compare-and-swap mismatch with this message; 2.4 writes no space after the comma.
_CAS_FAILED = "cas publish fail"


class _Options(msgspec.Struct, frozen=True, kw_only=True):
    filters: tuple[ConfigFilter, ...] = ()
    app_name: str | None = None


class Configs:
    """The one-shot operations of a configuration client: read, publish, remove and check the health."""

    def __init__(
        self,
        rpc: Rpc,
        local: LocalData[ConfigItem | None],
        *,
        namespace: str,
        filters: Sequence[ConfigFilter],
        app_name: str | None,
    ) -> None:
        self._rpc = rpc
        self._local = local
        self._namespace = namespace
        self._filters = filters
        self._app_name = app_name

    async def get(self, key: ConfigKey) -> ConfigItem | None:
        """Read a configuration; see `ConfigClient.get`."""
        fetch = partial(query, self._rpc, self._namespace, key, notify=False)
        return read(await self._local.read(local_key(self._namespace, key), fetch), self._filters)

    async def publish(self, draft: ConfigDraft, *, cas_md5: str | None) -> None:
        """Create or replace a configuration; see `ConfigClient.publish`."""
        for each in self._filters:
            draft = each.on_publish(draft)
        addition = {"type": draft.type or _DEFAULT_TYPE, "encryptedDataKey": draft.encrypted_data_key or ""}
        if self._app_name is not None:
            addition["appName"] = self._app_name
        request = ConfigPublishRequest(
            data_id=draft.data_id,
            group=draft.group,
            tenant=self._namespace,
            content=draft.content,
            cas_md5=cas_md5,
            addition_map=addition,
        )
        try:
            # A compare-and-swap that a server handled would fail when sent again, for a write that succeeded.
            await self._rpc.request(request, resource=self._resource(draft.key), idempotent=cas_md5 is None)
        except ServerError as exc:
            if cas_md5 is None or not exc.message.lower().startswith(_CAS_FAILED):
                raise
            message = f"{draft.data_id} of group {draft.group} has changed: {exc.message}"
            raise ConflictError(message, code=exc.code) from exc

    async def remove(self, key: ConfigKey) -> None:
        """Delete a configuration; see `ConfigClient.remove`."""
        request = ConfigRemoveRequest(data_id=key.data_id, group=key.group, tenant=self._namespace)
        await self._rpc.request(request, resource=self._resource(key))

    async def is_healthy(self) -> bool:
        """Return whether a server answers a health check; see `ConfigClient.is_healthy`."""
        return await is_healthy(self._rpc, "config")

    def _resource(self, key: ConfigKey) -> Resource:
        return Resource(module="config", namespace=self._namespace, group=key.group, name=key.data_id)


class _Open(msgspec.Struct, frozen=True):
    configs: Configs
    watches: Watches
    fuzzy: FuzzyWatches


class ConfigClient:
    """A client for the Nacos configuration service.

    The client works only inside its `async with` block; outside it, methods raise RuntimeError. You can enter it
    again after the block has ended.

    The client reconnects by itself, restores its watches and logs background errors.

    With a `storage`, a failover file overrides the server. If the server fails, the last snapshot is used, unless
    the server refused the permission.

    Calling Nacos or entering a block can raise UnavailableError, UnansweredError, AuthError or ServerError; see
    `asyncnacos.exceptions`.
    """

    def __init__(
        self,
        *,
        filters: Sequence[ConfigFilter] = (),
        app_name: str | None = None,
        **kwargs: Unpack[ClientArgs],
    ) -> None:
        """Check the arguments. The client connects when its block starts.

        Args:
            filters: Change the content when publishing and reading; see `ConfigFilter`.
            app_name: The name of your application, sent with the connection and each publish.
            **kwargs: See `ClientArgs`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        options = msgspec.convert({"filters": filters, "app_name": app_name}, _Options)
        self._settings = Settings.from_args(**kwargs)
        self._filters = options.filters
        self._app_name = options.app_name
        self._entry = SingleEntry("ConfigClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect to a server, within the timeout.

        Raises:
            RuntimeError: The client is already open.
        """
        settings = self._settings
        labels = {} if self._app_name is None else {"AppName": self._app_name}
        async with AsyncExitStack() as stack:
            stack.enter_context(self._entry)
            stack.callback(setattr, self, "_open", None)
            rpc = await stack.enter_async_context(open_remote("config", settings, handle=self._handle, labels=labels))
            local = await stack.enter_async_context(
                LocalData[ConfigItem | None](settings.storage, type=ConfigItem | None, failover=failover_item)
            )
            configs = Configs(rpc, local, namespace=settings.namespace, filters=self._filters, app_name=self._app_name)
            watches = Watches(
                rpc,
                local,
                namespace=settings.namespace,
                filters=self._filters,
                backoff=settings.backoff,
                timeout=settings.timeout,
            )
            fuzzy = FuzzyWatches(rpc, namespace=settings.namespace, backoff=settings.backoff, timeout=settings.timeout)
            self._open = _Open(configs, watches, fuzzy)
            stack.callback(watches.close)
            stack.callback(fuzzy.close)
            await stack.enter_async_context(background(each_session, rpc, watches.serve))
            await stack.enter_async_context(background(each_session, rpc, fuzzy.serve))
            await stack.enter_async_context(background(watches.follow_failover))
            self._stack = stack.pop_all()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self._stack.__aexit__(exc_type, exc, traceback)

    async def get(self, data_id: str, *, group: str = DEFAULT_GROUP) -> ConfigItem | None:
        """Read a configuration, or return None if it does not exist.

        Args:
            data_id: ASCII letters, digits and `_-.:`, at most 256.
            group: The same characters, at most 128.

        Raises:
            ValueError: `data_id` or `group` is invalid.
        """
        return await self._opened.configs.get(_key(data_id, group))

    async def publish(
        self,
        data_id: str,
        content: str,
        *,
        group: str = DEFAULT_GROUP,
        type: str | None = None,
        cas_md5: str | None = None,
    ) -> None:
        """Create or replace a configuration.

        A read right after a publish may return the old content for up to a few hundred milliseconds.

        Args:
            data_id: See `get`.
            content: The content; not blank.
            group: See `get`.
            type: The content type, such as `yaml`. None means `text`.
            cas_md5: Publish only if the stored content has this MD5, such as `ConfigItem.md5`. A configuration that
                does not exist is created anyway, and two publishes that create it at once may both succeed.

        Raises:
            ValueError: An argument is invalid.
            ConflictError: The stored content does not have the MD5 `cas_md5`.
            UnansweredError: The content may have been written; read it to find out.
        """
        arguments = {"data_id": data_id, "group": group, "content": content, "type": type}
        await self._opened.configs.publish(
            msgspec.convert(arguments, ConfigDraft), cas_md5=msgspec.convert(cas_md5, str | None)
        )

    async def remove(self, data_id: str, *, group: str = DEFAULT_GROUP) -> None:
        """Delete a configuration. Deleting one that does not exist succeeds.

        Raises:
            ValueError: `data_id` or `group` is invalid.
        """
        await self._opened.configs.remove(_key(data_id, group))

    def watch(
        self, data_id: str, *, group: str = DEFAULT_GROUP
    ) -> AbstractAsyncContextManager[AsyncIterator[ConfigItem | None]]:
        """Follow a configuration while the `async with` block runs.

        The iterator yields the current value, then the new one after each change. It yields None while the
        configuration does not exist. A slow reader skips to the latest value. The iteration ends when the client
        closes. A timeout around `anext` ends only that wait and loses nothing.

        A change to failover data is seen within 5 seconds.

        Args:
            data_id: See `get`.
            group: See `get`.

        Raises:
            ValueError: `data_id` or `group` is invalid.
        """
        return self._opened.watches.watch(_key(data_id, group))

    def fuzzy_watch(
        self, data_id_pattern: str, *, group_pattern: str = "*"
    ) -> AbstractAsyncContextManager[AsyncIterator[ConfigKeyEvent]]:
        """Follow which configurations match a pattern while the `async with` block runs.

        Needs Nacos 3. A pattern is an exact name, `*`, `prefix*`, `*suffix` or `*infix*`.

        The iterator yields an `added` event for each current match, then `added` and `removed` events as matches
        change. A slow reader gets only the net change of each configuration. The iteration ends when the client
        closes. A timeout around `anext` ends only that wait and loses nothing.

        Args:
            data_id_pattern: The pattern for data ids.
            group_pattern: The pattern for groups.

        Raises:
            ValueError: A pattern is invalid.
            UnsupportedError: The server has no fuzzy watch. Also raised while iterating, after a reconnection to
                such a server.
            ServerError: The server refused the watch. Also raised while iterating, for too many patterns or
                matches.
        """
        watched = msgspec.convert({"data_id": data_id_pattern, "group": group_pattern}, ConfigPattern)
        return self._opened.fuzzy.watch(watched)

    async def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return await self._opened.configs.is_healthy()

    def __repr__(self) -> str:
        return f"ConfigClient(namespace={self._settings.namespace!r})"

    @property
    def _opened(self) -> _Open:
        if self._open is None:
            raise RuntimeError("ConfigClient works only inside its async with block")
        return self._open

    async def _handle(self, request: Request[Any]) -> Response | None:
        # The server pushes only what the components asked for, so nothing is lost before they exist.
        if (opened := self._open) is None:
            return None
        match request:
            case ConfigChangeNotifyRequest(data_id=data_id, group=group):
                opened.watches.changed(ConfigKey(data_id=data_id or "", group=group or ""))
                return ConfigChangeNotifyResponse()
            case ConfigFuzzyWatchSyncRequest():
                opened.fuzzy.synced(request)
                return ConfigFuzzyWatchSyncResponse()
            case ConfigFuzzyWatchChangeNotifyRequest():
                opened.fuzzy.changed(request)
                return ConfigFuzzyWatchChangeNotifyResponse()
        return None


def _key(data_id: str, group: str) -> ConfigKey:
    return msgspec.convert({"data_id": data_id, "group": group}, ConfigKey)
