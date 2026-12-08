"""Fixtures shared by the tests."""

import asyncio
import os
import sys
from collections.abc import AsyncIterator
from typing import Any

import pytest
from hypothesis import HealthCheck, settings
from support.fake_nacos import FakeNacos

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

_Base = asyncio.ProactorEventLoop if sys.platform == "win32" else asyncio.SelectorEventLoop


class _Loop(_Base):
    """The event loop of each test, which ignores the late gRPC events meant for loops that closed before.

    grpc.aio hands the completion of a cancelled call to the loop that made it, also after that loop closed, as
    every test and every blocking client closes its own. Where the loops deliver the events, as on Linux and macOS,
    the loop that handles them logs `RuntimeError: Event loop is closed`, which the test runner of AnyIO would raise
    in whatever test runs next; the call had ended for its caller already, so nothing is lost. On Windows the
    thread of grpc that delivers the events may stop on that error instead, see the unit job of the CI workflow.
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
