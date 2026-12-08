"""FakeRpc: an Rpc without a network, which service tests script and inspect."""

import inspect
import itertools
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import aclosing, asynccontextmanager
from types import MappingProxyType
from typing import Any, TypeVar, cast

import anyio
import msgspec

from asyncnacos.exceptions import NacosError, UnansweredError, UnavailableError
from asyncnacos.protocol import Request, Resource, Response
from asyncnacos.transport.rpc import PushHandler, Session, check_response
from asyncnacos.utils.latest import Latest

__all__ = ["Answer", "FakeRpc", "FakeSession", "Sent"]

R = TypeVar("R", bound=Response)
M = TypeVar("M", bound=Request[Any])

Answer = Response | NacosError | Callable[[Any], Response | NacosError | Awaitable[Response | NacosError]]
"""What the fake answers a request with: a response, an error to raise, or a function of the request giving either.

The function may be async, so that a test can hold a request open while it acts.
"""


class Sent(msgspec.Struct, frozen=True, kw_only=True):
    """A request the fake received.

    Attributes:
        message: The request.
        resource: The resource it was sent for.
        session: The id of the session it was answered on.
        headers: The extra headers it was sent with.
        idempotent: Whether the transport may send it again.
    """

    message: Request[Any]
    resource: Resource
    session: str
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    idempotent: bool = True


class FakeSession:
    """A session of the fake, which ends when the fake drops it or starts the next one."""

    def __init__(self, id: str, abilities: Mapping[str, bool]) -> None:
        self.id = id
        self.abilities: Mapping[str, bool] = MappingProxyType(dict(abilities))
        self._closed = anyio.Event()
        # The requests sent on this session alone, which its end cuts off as a closing connection does, in the
        # order they were sent, so that a test runs the same way each time.
        self._requests: dict[anyio.CancelScope, None] = {}

    @property
    def closed(self) -> bool:
        """Whether the session has ended."""
        return self._closed.is_set()

    async def wait_closed(self) -> None:
        """Return once the session has ended."""
        await self._closed.wait()

    def end(self) -> None:
        """End the session."""
        self._closed.set()
        for request in self._requests:
            request.cancel()

    def __repr__(self) -> str:
        return f"FakeSession({self.id!r})"


class FakeRpc:
    """An Rpc whose sessions, answers and pushes a test controls.

    A request waits for a session within its timeout, as the real transport does, is recorded in `sent`, and is
    answered with the scripted answer of its type, or with a default instance of its response type. A response is
    checked as the real transport checks it, so a scripted failure raises AuthError or ServerError.

    A request sent on a given session raises UnansweredError, without waiting for its answer, as soon as that
    session ends, and UnavailableError when the session had ended before. Any other request is answered whatever
    happens to the session it was sent on. A request that got no answer within its timeout raises UnansweredError.
    Pushes go to the handler given to `open`.

    Attributes:
        sent: Every request answered, in order.
    """

    def __init__(self, *, timeout: float = 1.0) -> None:
        """Make a fake without a session.

        Args:
            timeout: The default time limit of a request, and how long `abilities` waits for a session.
        """
        self.sent: list[Sent] = []
        self._count = Latest(0)
        self._timeout = timeout
        self._answers: dict[type[Request[Any]], Answer] = {}
        self._ids = itertools.count(1)
        self._current: Latest[FakeSession | None] = Latest(None)
        self._handle: PushHandler | None = None

    @property
    def session(self) -> FakeSession | None:
        """The current session, or None while disconnected."""
        return self._current.value

    def answer(self, message_type: type[Request[R]], answer: Answer) -> None:
        """Answer every later request of `message_type` with `answer`, replacing what it was answered with."""
        self._answers[message_type] = answer

    def sent_of(self, message_type: type[M]) -> list[M]:
        """Return the requests of one type, in the order they were sent."""
        return [item.message for item in self.sent if isinstance(item.message, message_type)]

    async def requested(
        self, message_type: type[Request[R]], count: int = 1, *, timeout: float = 5.0
    ) -> list[Request[R]]:
        """Wait until `count` requests of `message_type` have been received in total, and return them all."""
        with anyio.fail_after(timeout):
            async with aclosing(aiter(self._count)) as counts:
                async for _ in counts:
                    if len(found := self.sent_of(message_type)) >= count:
                        return found
        raise AssertionError("FakeRpc stopped counting")

    def connect(self, *, abilities: Mapping[str, bool] | None = None) -> FakeSession:
        """End the current session, if any, and start a new one with the abilities of its server."""
        self.drop()
        session = FakeSession(f"session-{next(self._ids)}", abilities or {})
        self._current.publish(session)
        return session

    def drop(self) -> None:
        """End the current session, if any, and stay disconnected."""
        session = self._current.value
        if session is None:
            return

        session.end()
        self._current.publish(None)

    async def push(self, request: Request[Any]) -> Response | None:
        """Hand a pushed request to the handler and return its answer.

        Raises:
            AssertionError: The fake is not open.
        """
        assert self._handle is not None, "FakeRpc.push needs the handler given to open"
        return await self._handle(request)

    @asynccontextmanager
    async def open(self, handle: PushHandler) -> AsyncGenerator["FakeRpc"]:
        """Hold the fake as the Rpc of one client: pushes go to `handle`; leaving ends `sessions` iterations."""
        self._handle = handle
        try:
            yield self
        finally:
            self.drop()
            self._current.close()
            self._handle = None

    async def request(
        self,
        message: Request[R],
        *,
        resource: Resource,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        session: Session | None = None,
        idempotent: bool = True,
    ) -> R:
        """Answer a request; see `Rpc.request`. The fake never sends a request again, idempotent or not."""
        limit = self._timeout if timeout is None else timeout
        sent = Sent(message=message, resource=resource, session="", headers=dict(headers or {}), idempotent=idempotent)
        arrived = False
        with anyio.move_on_after(limit):
            # The sessions of this fake are FakeSessions.
            target = await self._wait_session() if session is None else cast(FakeSession, session)
            if target.closed:
                raise UnavailableError(f"{type(message).__name__} was not sent: its session {target.id} ended")
            arrived = True
            if session is None:
                return check_response(message, await self._answer(target, sent))
            return check_response(message, await self._answer_on(target, sent))
        if arrived:
            raise UnansweredError(f"{type(message).__name__} got no answer within {limit} s")
        raise UnavailableError(f"{type(message).__name__} was not handled within {limit} s: no session")

    async def sessions(self) -> AsyncGenerator[Session]:
        """Iterate over the current session and each new one; see `Rpc.sessions`."""
        async with aclosing(aiter(self._current)) as sessions:
            async for session in sessions:
                if session is not None:
                    yield session

    async def abilities(self) -> Mapping[str, bool]:
        """Return the abilities of the current session, waiting for one; see `Rpc.abilities`."""
        with anyio.move_on_after(self._timeout):
            return (await self._wait_session()).abilities
        raise UnavailableError(f"No session within {self._timeout} s")

    async def _wait_session(self) -> FakeSession:
        async with aclosing(aiter(self._current)) as sessions:
            async for session in sessions:
                if session is not None:
                    return session
        raise UnavailableError("FakeRpc is closed")

    async def _answer(self, session: FakeSession, sent: Sent) -> Response:
        self.sent.append(msgspec.structs.replace(sent, session=session.id))
        self._count.publish(len(self.sent))
        return await self._respond(sent.message)

    async def _answer_on(self, session: FakeSession, sent: Sent) -> Response:
        with anyio.CancelScope() as cut:
            session._requests[cut] = None
            try:
                response = await self._answer(session, sent)
            finally:
                session._requests.pop(cut, None)
            if not session.closed:
                return response
        raise UnansweredError(f"{type(sent.message).__name__} lost its session {session.id}")

    async def _respond(self, message: Request[Any]) -> Response:
        answer = self._answers.get(type(message), message.response_type())
        result = answer if isinstance(answer, Response | NacosError) else answer(message)
        if inspect.isawaitable(result):
            result = await result
        if isinstance(result, NacosError):
            raise result
        return result
