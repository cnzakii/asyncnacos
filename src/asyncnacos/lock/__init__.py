"""The lock service: LockClient and the leases of the locks it holds."""

from .client import LockClient
from .lease import Lease

__all__ = ["Lease", "LockClient"]
