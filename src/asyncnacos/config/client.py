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
    """A client of the Nacos configuration service, open while its `async with` block runs.

    Entering connects to a server and starts the background work: listening to the watched configurations on
    each session, reading their failover data and saving snapshots. Leaving normally ends every watch, saves
    pending snapshots and closes the connection after answering the push in progress. Leaving by an exception or
    a cancellation releases everything at once. Background failures are logged and retried, never raised into
    the block.

    Calling a method outside the block raises RuntimeError. One block may be open at a time: entering the client
    while it is open raises RuntimeError, and entering it again after its block has left reconnects.
    """

    def __init__(
        self,
        *,
        filters: Sequence[ConfigFilter] = (),
        app_name: str | None = None,
        **kwargs: Unpack[ClientArgs],
    ) -> None:
        """Validate the arguments; nothing connects until the client is entered.

        Args:
            filters: Applied in order to what is published, and in reverse order to what is read.
            app_name: The name of the application, sent as the `AppName` label of the connection and as the
                `appName` of each publish.
            **kwargs: The arguments every client takes; see `ClientArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range.
        """
        options = msgspec.convert({"filters": filters, "app_name": app_name}, _Options)
        self._settings = Settings.from_args(**kwargs)
        self._filters = options.filters
        self._app_name = options.app_name
        self._entry = SingleEntry("ConfigClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect and start the background work.

        Raises:
            UnavailableError: No server was ready within the timeout.
            AuthError: The server refused the credentials.
            ServerError: The login failed otherwise.
            RuntimeError: The client is open already.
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
        """Read a configuration.

        Failover data of the key wins over the server. A server that answers that the configuration is being
        written is asked again with the backoff within the timeout. When the server fails, for any reason but a
        refused permission, the last snapshot of the key is returned instead. The filters read the result in
        reverse order.

        Args:
            data_id: The data id: letters, digits and `_-.:`.
            group: The group, of the same characters.

        Returns:
            The configuration, or None when it does not exist.

        Raises:
            ValueError: `data_id` or `group` is invalid.
            UnavailableError: No server answered, or the configuration was still being written at the timeout,
                and there is no snapshot of the key.
            AuthError: The server refused the permission, whether or not there is a snapshot.
            ServerError: The server answered with another failure and there is no snapshot of the key.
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
        """Create or replace a configuration, after the filters processed it in order.

        The server may acknowledge the write before `get` and `watch` can see it, by some tens to hundreds of
        milliseconds, so a read right after a publish may still return the previous content.

        A publish that the connection fails on is sent again within the timeout, except one with `cas_md5`: the
        server may have written it, and would then refuse it the second time.

        Args:
            data_id: The data id: letters, digits and `_-.:`.
            content: The content, which must not be blank.
            group: The group, of the same characters as `data_id`.
            type: The content type, such as `yaml`; None stores `text`.
            cas_md5: Publish only if the stored content has this MD5, such as `ConfigItem.md5`. A configuration
                that does not exist is created whatever the MD5, and the server does not guard the creation: of
                two publishes that create it at once, both may succeed, the last one winning.

        Raises:
            ValueError: `data_id`, `group` or `content` is invalid.
            ConflictError: The stored content no longer has the MD5 `cas_md5`.
            UnavailableError: No server answered. With `cas_md5`, as UnansweredError when the connection failed
                after the publish was sent: the outcome is then unknown, and reading the configuration tells
                whether it was written.
            AuthError: The server refused the permission.
            ServerError: The server answered with another failure.
        """
        arguments = {"data_id": data_id, "group": group, "content": content, "type": type}
        await self._opened.configs.publish(
            msgspec.convert(arguments, ConfigDraft), cas_md5=msgspec.convert(cas_md5, str | None)
        )

    async def remove(self, data_id: str, *, group: str = DEFAULT_GROUP) -> None:
        """Delete a configuration; deleting one that does not exist succeeds.

        Args:
            data_id: The data id.
            group: The group.

        Raises:
            ValueError: `data_id` or `group` is invalid.
            UnavailableError: No server answered.
            AuthError: The server refused the permission.
            ServerError: The server answered with another failure.
        """
        await self._opened.configs.remove(_key(data_id, group))

    def watch(
        self, data_id: str, *, group: str = DEFAULT_GROUP
    ) -> AbstractAsyncContextManager[AsyncIterator[ConfigItem | None]]:
        """Follow a configuration while the context is open.

        The iterator yields the current value first, as `get` reads it, then the latest value after each change:
        None while the configuration does not exist. A reader that falls behind skips to the latest value. The
        iteration ends when the client closes. A wait for the next value that is cancelled, as by a timeout,
        loses nothing, and the iteration goes on.

        Failover data of the key wins over the server, and a change to it is seen within 5 seconds. Once it is
        deleted, the iteration returns to the server value, or keeps the failover value until the server sends
        one.

        Watches of one key share one listen on the server. Entering the first of them waits for the listen and
        the first read; leaving the last of them normally stops the listen.

        Args:
            data_id: The data id.
            group: The group.

        Raises:
            ValueError: `data_id` or `group` is invalid, on calling.
            UnavailableError: On entering, no server answered within the timeout and there is no snapshot of the
                key.
            AuthError: On entering, the server refused the permission, whether or not there is a snapshot.
            ServerError: On entering, the server refused to listen to the key or to read it, and there is no
                snapshot of the key.
        """
        return self._opened.watches.watch(_key(data_id, group))

    def fuzzy_watch(
        self, data_id_pattern: str, *, group_pattern: str = "*"
    ) -> AbstractAsyncContextManager[AsyncIterator[ConfigKeyEvent]]:
        """Follow which configurations of the namespace match the patterns while the context is open.

        Needs Nacos 3. A pattern is exact, `*`, `prefix*`, `*suffix` or `*infix*`. The iterator yields an `added`
        event for each matching key the server reports, then `added` and `removed` events as keys start and stop
        matching. A reader that falls behind gets at most one pending event per key, and none for a key that came
        and went meanwhile. The iteration ends when the client closes. A wait for the next event that is
        cancelled, as by a timeout, loses nothing, and the iteration goes on.

        Watches of one pattern share one watch on the server, which is watched again after each reconnection. If
        the client reconnects to a server that cannot keep the watch, the iteration raises; a watch started
        afterwards starts afresh.

        Args:
            data_id_pattern: The pattern of the data ids.
            group_pattern: The pattern of the groups; every group by default.

        Raises:
            ValueError: A pattern is invalid, on calling.
            UnsupportedError: On entering, the server has no fuzzy watch; while iterating, the client
                reconnected to such a server.
            UnavailableError: On entering, no server answered.
            AuthError: On entering, the server refused the permission.
            ServerError: On entering, the server refused the watch, such as for too many patterns; while
                iterating, it refused it again after a reconnection.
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
