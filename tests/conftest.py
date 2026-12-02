"""Fixtures shared by the tests."""

from collections.abc import AsyncIterator

import pytest
from support.fake_nacos import FakeNacos


@pytest.fixture(scope="session")
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def nacos() -> AsyncIterator[FakeNacos]:
    """A started FakeNacos with the default behavior."""
    async with FakeNacos() as fake:
        yield fake
