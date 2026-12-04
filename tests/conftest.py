"""Fixtures shared by the tests."""

import asyncio
import sys
from collections.abc import AsyncIterator
from typing import Any

import pytest
from support.fake_nacos import FakeNacos

_Base = asyncio.ProactorEventLoop if sys.platform == "win32" else asyncio.SelectorEventLoop


class _Loop(_Base):
    """The event loop of each test, which ignores the late gRPC events meant for loops that closed before.

    grpc.aio hands the completion of a cancelled call to the loop that made it, also after that loop closed; the
    loop that handles the events then logs `RuntimeError: Event loop is closed`, which the test runner of AnyIO
    would raise in whatever test runs next. The call had ended for its caller already, so nothing is lost.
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
