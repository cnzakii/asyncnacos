"""Messages of the configuration service."""

from typing import ClassVar, TypeVar

import msgspec

from .base import Request, Response

__all__ = [
    "ConfigBatchListenRequest",
    "ConfigChangeBatchListenResponse",
    "ConfigChangeNotifyRequest",
    "ConfigChangeNotifyResponse",
    "ConfigContext",
    "ConfigFuzzyWatchChangeNotifyRequest",
    "ConfigFuzzyWatchChangeNotifyResponse",
    "ConfigFuzzyWatchContext",
    "ConfigFuzzyWatchRequest",
    "ConfigFuzzyWatchResponse",
    "ConfigFuzzyWatchSyncRequest",
    "ConfigFuzzyWatchSyncResponse",
    "ConfigListenContext",
    "ConfigPublishRequest",
    "ConfigPublishResponse",
    "ConfigQueryRequest",
    "ConfigQueryResponse",
    "ConfigRemoveRequest",
    "ConfigRemoveResponse",
]

R = TypeVar("R", bound=Response)


class ConfigListenContext(msgspec.Struct, frozen=True, kw_only=True, rename="camel", omit_defaults=True):
    """A configuration a client listens to, with the MD5 it holds.

    Attributes:
        group: The group.
        md5: The md5 of the content the client holds.
        data_id: The data id.
        tenant: The namespace id.
    """

    group: str | None = None
    md5: str | None = None
    data_id: str | None = None
    tenant: str | None = None


class ConfigContext(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """The identity of a configuration, as the server reports a change.

    Attributes:
        group: The group.
        data_id: The data id.
        tenant: The namespace id.
    """

    group: str | None = None
    data_id: str | None = None
    tenant: str | None = None


class ConfigFuzzyWatchContext(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """One configuration of a ConfigFuzzyWatchSyncRequest.

    Attributes:
        group_key: The key of the configuration.
        changed_type: `ADD_CONFIG`, `DELETE_CONFIG` or `CONFIG_CHANGED`.
    """

    group_key: str | None = None
    changed_type: str | None = None


class _ConfigRequest(Request[R], frozen=True):
    """The fields that identify a configuration in a request of the client."""

    data_id: str | None = None
    group: str | None = None
    tenant: str | None = None


class ConfigQueryResponse(Response, frozen=True):
    """The answer to a ConfigQueryRequest.

    The `result_code` of a missing configuration is 500 and its `error_code` 300. Error code 400 says that the
    configuration is being written and asks for a later read; see
    alibaba/nacos@3.3.1:config/src/main/java/com/alibaba/nacos/config/server/remote/ConfigQueryRequestHandler.java:211

    Attributes:
        content: The content.
        encrypted_data_key: The key that encrypted the content.
        content_type: The type of the content, such as `yaml`.
        md5: The md5 of the content.
        last_modified: The time of the last change, in milliseconds.
        beta: Whether the content is a beta version.
        tag: The tag of the configuration.
    """

    busy_codes: ClassVar[frozenset[int]] = frozenset({400})

    content: str | None = None
    encrypted_data_key: str | None = None
    content_type: str | None = None
    md5: str | None = None
    last_modified: int = 0
    beta: bool = False
    tag: str | None = None


class ConfigQueryRequest(_ConfigRequest[ConfigQueryResponse], frozen=True):
    """Reads a configuration.

    Attributes:
        data_id: The data id.
        group: The group.
        tenant: The namespace id.
        tag: The tag of a tagged configuration.
        local_md5: The md5 the client holds.
    """

    tag: str | None = None
    local_md5: str | None = None


class ConfigPublishResponse(Response, frozen=True):
    """The answer to a ConfigPublishRequest."""


class ConfigPublishRequest(_ConfigRequest[ConfigPublishResponse], frozen=True):
    """Creates or replaces a configuration.

    Attributes:
        data_id: The data id.
        group: The group.
        tenant: The namespace id.
        content: The new content.
        cas_md5: The md5 the stored content must have for the publish to succeed.
        addition_map: Extra properties, such as `type`, `appName` and `encryptedDataKey`.
    """

    content: str | None = None
    cas_md5: str | None = None
    addition_map: dict[str, str] | None = None


class ConfigRemoveResponse(Response, frozen=True):
    """The answer to a ConfigRemoveRequest."""


class ConfigRemoveRequest(_ConfigRequest[ConfigRemoveResponse], frozen=True):
    """Deletes a configuration.

    Attributes:
        data_id: The data id.
        group: The group.
        tenant: The namespace id.
        tag: The tag of a tagged configuration.
    """

    tag: str | None = None


class ConfigChangeBatchListenResponse(Response, frozen=True):
    """The answer to a ConfigBatchListenRequest.

    Attributes:
        changed_configs: The configurations whose MD5 differs from the one the client sent.
    """

    changed_configs: list[ConfigContext] = msgspec.field(default_factory=list)


class ConfigBatchListenRequest(_ConfigRequest[ConfigChangeBatchListenResponse], frozen=True):
    """Starts or stops listening to configurations.

    Attributes:
        listen: True to listen, False to stop.
        config_listen_contexts: The configurations and the MD5 the client holds of each.
    """

    listen: bool = True
    config_listen_contexts: list[ConfigListenContext] = msgspec.field(default_factory=list)


class ConfigChangeNotifyResponse(Response, frozen=True):
    """The answer to a ConfigChangeNotifyRequest."""


class ConfigChangeNotifyRequest(Request[ConfigChangeNotifyResponse], frozen=True):
    """Pushed by the server when a configuration changed.

    Attributes:
        data_id: The data id.
        group: The group.
        tenant: The namespace id.
    """

    data_id: str | None = None
    group: str | None = None
    tenant: str | None = None


class ConfigFuzzyWatchResponse(Response, frozen=True):
    """The answer to a ConfigFuzzyWatchRequest."""


class ConfigFuzzyWatchRequest(Request[ConfigFuzzyWatchResponse], frozen=True):
    """Starts or stops watching the configurations that match a pattern.

    Attributes:
        group_key_pattern: The pattern of the group keys to watch.
        received_group_keys: The group keys the client already knows.
        watch_type: `WATCH` or `CANCEL_WATCH`.
        initializing: Whether the client has not yet received all the group keys that matched when the watch
            started.
    """

    group_key_pattern: str | None = None
    received_group_keys: list[str] | None = None
    watch_type: str | None = None
    initializing: bool = False


class ConfigFuzzyWatchSyncResponse(Response, frozen=True):
    """The answer to a ConfigFuzzyWatchSyncRequest."""


class ConfigFuzzyWatchSyncRequest(Request[ConfigFuzzyWatchSyncResponse], frozen=True):
    """Pushed by the server with the configurations that match a watched pattern.

    Attributes:
        group_key_pattern: The pattern the configurations match.
        contexts: The configurations of this batch.
        sync_type: `FUZZY_WATCH_INIT_NOTIFY`, `FINISH_FUZZY_WATCH_INIT_NOTIFY` or `FUZZY_WATCH_DIFF_SYNC_NOTIFY`.
        total_batch: The number of batches.
        current_batch: The index of this batch.
    """

    group_key_pattern: str | None = None
    contexts: list[ConfigFuzzyWatchContext] | None = None
    sync_type: str | None = None
    total_batch: int = 0
    current_batch: int = 0


class ConfigFuzzyWatchChangeNotifyResponse(Response, frozen=True):
    """The answer to a ConfigFuzzyWatchChangeNotifyRequest."""


class ConfigFuzzyWatchChangeNotifyRequest(Request[ConfigFuzzyWatchChangeNotifyResponse], frozen=True):
    """Pushed by the server when a configuration of a watched pattern changed.

    Attributes:
        group_key: The key of the configuration.
        change_type: `ADD_CONFIG`, `DELETE_CONFIG` or `CONFIG_CHANGED`.
    """

    group_key: str | None = None
    change_type: str | None = None
