"""Local snapshots and failover data."""

from .base import Storage, StorageKey
from .file import FileStorage

__all__ = ["FileStorage", "Storage", "StorageKey"]
