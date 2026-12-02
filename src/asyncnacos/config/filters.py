"""ConfigFilter, the contract of a filter of the content that a client publishes and reads."""

from typing import Protocol, runtime_checkable

from .models import ConfigDraft, ConfigItem

__all__ = ["ConfigFilter"]


@runtime_checkable
class ConfigFilter(Protocol):
    """Transforms content between the caller and the server, such as by encrypting it.

    A client applies its filters to a publish in order, and to what it reads in reverse order. A filter runs in
    the event loop and must not block it.
    """

    def on_publish(self, draft: ConfigDraft) -> ConfigDraft:
        """Return the draft to send instead of `draft`."""
        ...

    def on_read(self, item: ConfigItem) -> ConfigItem:
        """Return the item to hand to the caller instead of `item`."""
        ...
