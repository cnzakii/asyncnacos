import logging

import anyio
import pytest

from asyncnacos.exceptions import UnavailableError
from asyncnacos.utils.failure import report_failure, report_recovery

pytestmark = [pytest.mark.anyio, pytest.mark.virtual_clock]

_LOGGER = "asyncnacos.utils.failure"


def _logged(caplog: pytest.LogCaptureFixture) -> list[tuple[int, str]]:
    return [(record.levelno, record.getMessage()) for record in caplog.records if record.name == _LOGGER]


async def test_an_action_warns_on_its_first_failure_only_until_the_task_recovers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER)

    report_recovery()
    for _ in range(3):
        report_failure(UnavailableError("down"), "connect", 1.0)
    report_recovery()
    report_recovery()
    report_failure(UnavailableError("down again"), "connect")

    assert _logged(caplog) == [
        (logging.WARNING, "Could not connect; retrying in 1.0 s: down"),
        (logging.DEBUG, "Could not connect; retrying in 1.0 s: down"),
        (logging.DEBUG, "Could not connect; retrying in 1.0 s: down"),
        (logging.INFO, "Recovered from the failures to connect"),
        (logging.WARNING, "Could not connect: down again"),
    ]


async def test_a_failure_of_the_system_such_as_a_full_disk_is_a_warning_without_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER)

    report_failure(OSError(28, "No space left on device"), "save the snapshot of app.yaml")

    records = [record for record in caplog.records if record.name == _LOGGER]
    assert [(record.levelno, record.getMessage(), record.exc_info) for record in records] == [
        (logging.WARNING, "Could not save the snapshot of app.yaml: [Errno 28] No space left on device", None)
    ]


async def test_a_bug_is_an_error_with_its_traceback_on_its_first_failure(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER)
    error = LookupError("bug")

    report_failure(error, "sync")
    report_failure(error, "sync")

    records = [record for record in caplog.records if record.name == _LOGGER]
    assert [(record.levelno, record.exc_info and record.exc_info[1]) for record in records] == [
        (logging.ERROR, error),
        (logging.DEBUG, error),
    ]


async def test_each_task_and_each_action_warns_on_its_own(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER)

    async def fail() -> None:
        report_failure(UnavailableError("down"), "connect")

    report_failure(UnavailableError("down"), "connect")
    # The child copies the context of this task, which already holds a failure of the action.
    async with anyio.create_task_group() as task_group:
        task_group.start_soon(fail)
    report_failure(UnavailableError("down"), "listen")
    report_failure(UnavailableError("down"), "connect")

    assert [level for level, _ in _logged(caplog)] == [logging.WARNING] * 3 + [logging.DEBUG]
