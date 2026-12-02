"""Sources of the server list."""

from .address_server import AddressServer
from .base import ServerSource
from .static import StaticServers

__all__ = ["AddressServer", "ServerSource", "StaticServers"]
