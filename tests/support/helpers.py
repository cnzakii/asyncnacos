"""Small helpers that many tests share: FAST, a backoff without waits, and unanswered, a push handler."""

from typing import Any

from asyncnacos.protocol import Request, Response
from asyncnacos.utils.backoff import Backoff

__all__ = ["FAST", "unanswered"]

FAST = Backoff(initial=0.01, maximum=0.01)
"""A backoff whose delays are too short to slow a test down."""


async def unanswered(request: Request[Any]) -> Response | None:
    """A push handler that answers nothing."""
    return None
