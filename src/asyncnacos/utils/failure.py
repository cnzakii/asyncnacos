"""report_failure and report_recovery, the one way background work reports the failures it retries or goes on
without, and their end, and log_failure and log_recovery, the lines they log."""

import logging
from collections.abc import Iterable
from contextvars import ContextVar

import anyio

from asyncnacos.exceptions import NacosError

__all__ = ["log_failure", "log_recovery", "report_failure", "report_recovery"]

_logger = logging.getLogger(__name__)


class _Failing:
    """The actions that have failed in one task since it last recovered, in the order they first failed."""

    def __init__(self, task: int) -> None:
        self.task = task
        self.actions: dict[str, None] = {}


# Held in the context of the task, which its child tasks copy; the task id tells their own state from it.
_failing: ContextVar[_Failing | None] = ContextVar("_failing", default=None)


def log_failure(error: Exception, action: str, delay: float | None, *, repeated: bool) -> None:
    """Log that `action` failed with `error`, as a repeat or not; see `report_failure`, which tells them apart."""
    retry = "" if delay is None else f"; retrying in {delay:.1f} s"
    if isinstance(error, NacosError | OSError):
        message = error.message if isinstance(error, NacosError) else str(error)
        _logger.log(logging.DEBUG if repeated else logging.WARNING, "Could not %s%s: %s", action, retry, message)
    else:
        _logger.log(logging.DEBUG if repeated else logging.ERROR, "Could not %s%s", action, retry, exc_info=error)


def log_recovery(actions: Iterable[str]) -> None:
    """Log that `actions`, whose failures were logged, succeeded again."""
    _logger.info("Recovered from the failures to %s", "; ".join(actions))


def report_failure(error: Exception, action: str, delay: float | None = None) -> None:
    """Log a failure of background work, which is retried after `delay` seconds unless `delay` is None.

    A NacosError, such as an unreachable server, or an OSError, such as a full disk, is a warning; any other
    exception is a bug and is logged as an error with its traceback. Only the first failure of an action in a
    task is logged so; its repeats are logged at debug level until the task calls `report_recovery`, so that an
    outage does not flood the log. Background work, such as a transport's or a login's, catches every Exception
    and reports it here, then retries, or goes on without what failed, so that no failure reaches the caller.

    Args:
        error: What the work raised.
        action: What failed, completing "Could not ...", such as "listen to the watched configurations".
        delay: Seconds until the retry, or None when the message names no delay, as when the work goes on without
            what failed.
    """
    failing = _current()
    log_failure(error, action, delay, repeated=action in failing.actions)
    failing.actions[action] = None


def report_recovery() -> None:
    """Note that the background work of the current task succeeded, which logs once after the failures it reported.

    Call it after each success of work that reports its failures with `report_failure`; it logs nothing unless a
    failure was reported since the last recovery.
    """
    failing = _failing.get()
    if failing is None or failing.task != anyio.get_current_task().id or not failing.actions:
        return

    log_recovery(failing.actions)
    failing.actions.clear()


def _current() -> _Failing:
    task = anyio.get_current_task().id
    failing = _failing.get()
    if failing is None or failing.task != task:
        failing = _Failing(task)
        _failing.set(failing)
    return failing
