"""The abilities the client announces and the server returns."""

from collections.abc import Mapping
from types import MappingProxyType

__all__ = ["CLIENT_ABILITIES", "FUZZY_WATCH", "LOCK"]

FUZZY_WATCH = "fuzzyWatch"
"""The server, or the client, supports the fuzzy watch of configurations and services."""

LOCK = "lock"
"""The server, or the client, supports distributed locks."""

CLIENT_ABILITIES: Mapping[str, bool] = MappingProxyType({FUZZY_WATCH: True, LOCK: True})
"""The ability table of the connection setup: what this client implements of the SDK client abilities."""
