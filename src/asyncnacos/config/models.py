"""The configuration models: keys, items, drafts and the events of a fuzzy watch."""

from typing import Annotated, Literal

import msgspec

__all__ = ["DEFAULT_GROUP", "ConfigDraft", "ConfigItem", "ConfigKey", "ConfigKeyEvent", "ConfigPattern"]

DEFAULT_GROUP = "DEFAULT_GROUP"
"""The group used when you give none."""

# The rules of the server, alibaba/nacos@3.3.1:common/src/main/java/com/alibaba/nacos/common/paramcheck/ParamCheckRule.java:34-44
_NAME = r"\A[A-Za-z0-9_.:-]+\Z"
_PATTERN = r"\A(?:\*|\*?[A-Za-z0-9_.:-]+\*?)\Z"

DataId = Annotated[str, msgspec.Meta(pattern=_NAME, max_length=256)]
"""A data id: not blank, at most 256 ASCII letters, digits and `_-.:`, as the server requires."""

Group = Annotated[str, msgspec.Meta(pattern=_NAME, max_length=128)]
"""A group: not blank, at most 128 ASCII letters, digits and `_-.:`, as the server requires."""

NamePattern = Annotated[str, msgspec.Meta(pattern=_PATTERN, max_length=256)]
"""A pattern of data ids or groups: `*`, or a data id with `*` before it, after it or both."""

Content = Annotated[str, msgspec.Meta(pattern=r"\S")]
"""The content of a configuration, which is not blank."""


class ConfigKey(msgspec.Struct, frozen=True, kw_only=True, order=True):
    """The data id and group that identify a configuration in a namespace.

    Attributes:
        data_id: The data id.
        group: The group.
    """

    data_id: DataId
    group: Group = DEFAULT_GROUP


class ConfigPattern(msgspec.Struct, frozen=True, kw_only=True):
    """The configurations that a fuzzy watch follows.

    Attributes:
        data_id: The pattern of the data ids: exact, `*`, `prefix*`, `*suffix` or `*infix*`.
        group: The pattern of the groups, of the same form.
    """

    data_id: NamePattern
    group: NamePattern = "*"


class ConfigItem(msgspec.Struct, frozen=True, kw_only=True):
    """A configuration that the client read.

    Attributes:
        data_id: The data id.
        group: The group.
        content: The content, after the filters.
        md5: The MD5 of the stored content, before the filters; see `cas_md5` of `ConfigClient.publish`.
        type: The content type, such as `yaml`, or None.
        encrypted_data_key: The data key of encrypted content, or None.
        last_modified: The time of the last change, in milliseconds since the epoch, or None.
    """

    data_id: str
    group: str
    content: str
    md5: str
    type: str | None = None
    encrypted_data_key: str | None = None
    last_modified: int | None = None

    @property
    def key(self) -> ConfigKey:
        """The key of the configuration."""
        return ConfigKey(data_id=self.data_id, group=self.group)


class ConfigDraft(msgspec.Struct, frozen=True, kw_only=True):
    """A configuration to publish, as the filters see it.

    Attributes:
        data_id: The data id.
        group: The group.
        content: The content; not blank.
        type: The content type, such as `yaml`. None means `text`.
        encrypted_data_key: The data key of encrypted content, or None.
    """

    data_id: DataId
    group: Group = DEFAULT_GROUP
    content: Content
    type: str | None = None
    encrypted_data_key: str | None = None

    @property
    def key(self) -> ConfigKey:
        """The key of the configuration."""
        return ConfigKey(data_id=self.data_id, group=self.group)


class ConfigKeyEvent(msgspec.Struct, frozen=True, kw_only=True):
    """A configuration started or stopped matching a fuzzy watch.

    Attributes:
        kind: `added` or `removed`.
        key: The configuration.
    """

    kind: Literal["added", "removed"]
    key: ConfigKey
