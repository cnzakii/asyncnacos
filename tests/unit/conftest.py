"""Fixtures of the unit tests."""

from typing import Any

import pytest
from support.stateful import VirtualLoop


@pytest.fixture
def anyio_backend(
    request: pytest.FixtureRequest, anyio_backend: tuple[str, dict[str, Any]]
) -> tuple[str, dict[str, Any]]:
    """The backend of the session, but a VirtualLoop for a test marked `virtual_clock`, unless `virtual_clock(False)`.

    On a VirtualLoop the timers and timeouts of a test come due in order, whatever the speed of the machine. It
    suits tests whose fakes do no I/O and start no thread, which the loop never waits for.
    """
    marker = request.node.get_closest_marker("virtual_clock")
    if marker is None or marker.args == (False,):
        return anyio_backend
    return "asyncio", {"loop_factory": VirtualLoop}
