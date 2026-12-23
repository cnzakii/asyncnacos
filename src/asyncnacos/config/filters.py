"""ConfigFilter, the contract of a filter of the content that a client publishes and reads."""

from typing import Protocol, runtime_checkable

from .models import ConfigDraft, ConfigItem

__all__ = ["ConfigFilter"]


@runtime_checkable
class ConfigFilter(Protocol):
    """Changes content on its way to and from the server, for example to encrypt it.

    Several filters apply in order when publishing and in reverse order when reading, also to failover and snapshot
    data. A filter runs in the event loop, so it must not block.
    """

    def on_publish(self, draft: ConfigDraft) -> ConfigDraft:
        """Return the draft to publish in place of `draft`."""
        ...

    def on_read(self, item: ConfigItem) -> ConfigItem:
        """Return the item to give the caller in place of `item`."""
        ...
