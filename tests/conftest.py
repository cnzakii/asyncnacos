"""Fixtures shared by the tests."""

import os
from collections.abc import AsyncIterator
from typing import Any

import pytest
from hypothesis import HealthCheck, settings
from support.fake_nacos import FakeNacos

from asyncnacos.sync.portal import EventLoop

# The property tests try the same examples on every run, so that CI never fails on an example it did not fail on
# before. HYPOTHESIS_PROFILE=long searches much longer, with new examples each time.
settings.register_profile(
    "default",
    max_examples=30,
    derandomize=True,
    database=None,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
settings.register_profile(
    "long", parent=settings.get_profile("default"), max_examples=3000, derandomize=False, database=None
)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))


class _Loop(EventLoop):
    """The event loop of each test: an EventLoop that also ignores the late gRPC completions of other loops.

    On Linux and macOS a running loop hands grpc.aio's completions over, and one for the closed loop of a
    blocking client raises `RuntimeError: Event loop is closed` in it, which the test runner of AnyIO would raise
    in whatever test runs next. The call had ended already, so nothing is lost.
    """

    def call_exception_handler(self, context: dict[str, Any]) -> None:
        exc = context.get("exception")
        late_grpc_event = (
            isinstance(exc, RuntimeError)
            and str(exc) == "Event loop is closed"
            and "PollerCompletionQueue._handle_events" in repr(context.get("handle"))
        )
        if not late_grpc_event:
            super().call_exception_handler(context)


@pytest.fixture(scope="session")
def anyio_backend() -> tuple[str, dict[str, Any]]:
    return "asyncio", {"loop_factory": _Loop}


@pytest.fixture
async def nacos() -> AsyncIterator[FakeNacos]:
    """A started FakeNacos with the default behavior."""
    async with FakeNacos() as fake:
        yield fake
