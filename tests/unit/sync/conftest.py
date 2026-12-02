"""Fixtures of the blocking clients, whose fakes run on an event loop of their own."""

from collections.abc import Iterator

import pytest
from anyio.from_thread import BlockingPortal, start_blocking_portal
from support.fake_nacos import FakeNacos


@pytest.fixture
def fake_loop() -> Iterator[BlockingPortal]:
    """An event loop in a thread of its own for the fakes, apart from the clients under test."""
    with start_blocking_portal("asyncio") as portal:
        yield portal


@pytest.fixture
def nacos(fake_loop: BlockingPortal) -> Iterator[FakeNacos]:
    """A started FakeNacos with the default behavior, on the loop of `fake_loop`."""
    with fake_loop.wrap_async_context_manager(fake_loop.call(FakeNacos)) as fake:
        yield fake
