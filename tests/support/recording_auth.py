"""RecordingAuth: an AuthProvider that records what the requests of a client are signed for."""

from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from typing import Any

from asyncnacos.protocol import Resource

__all__ = ["RecordingAuth"]


class RecordingAuth:
    """Credentials that need no login; as their own signer, they record each resource and add no header.

    Attributes:
        signed: The resource of every request signed, in order.
    """

    def __init__(self) -> None:
        self.signed: list[Resource] = []

    @asynccontextmanager
    async def login(self, *args: Any, **kwargs: Any) -> AsyncGenerator["RecordingAuth"]:
        """Yield the signer, itself."""
        yield self

    def headers(self, resource: Resource) -> Mapping[str, str]:
        """Record the resource."""
        self.signed.append(resource)
        return {}

    def refresh(self) -> None:
        """Do nothing: there is nothing to renew."""
