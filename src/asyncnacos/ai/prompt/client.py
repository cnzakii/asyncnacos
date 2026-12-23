"""PromptClient, the client of the Prompt registry of Nacos."""

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from functools import partial
from types import TracebackType
from typing import Any, Self

import msgspec

from asyncnacos.core.args import ConnectionArgs, Settings, Unpack
from asyncnacos.core.polled import Polled
from asyncnacos.core.remote import is_healthy, open_remote
from asyncnacos.core.sessions import each_session
from asyncnacos.protocol import PUBLIC_NAMESPACE, Request, Response
from asyncnacos.transport.rpc import Rpc
from asyncnacos.utils.background import background
from asyncnacos.utils.single import SingleEntry

from .models import Prompt, PromptQuery
from .query import query

__all__ = ["PromptClient"]


class _Open(msgspec.Struct, frozen=True):
    rpc: Rpc
    namespace: str
    subscriptions: Polled[PromptQuery, Prompt]


class PromptClient:
    """A read-only client of the Prompt registry of Nacos, open while its `async with` block runs.

    Nacos keeps versions of each prompt, under a key: a template, and the variables it holds. Labels, such as
    `prod`, name a version each, and can be moved. A program reads a prompt with `get`, or follows it with
    `subscribe`; publishing prompts and filling in their templates are not the client's work.

    The Prompt registry needs Nacos 3.2 or later. A server declares no ability for it, so an earlier one is not
    told apart when the client connects, but by the first read, which raises UnsupportedError.

    A prompt is private to its owner by default, so an account that may only read, on a server with
    authentication on, can get None for a prompt that exists; see
    https://github.com/alibaba/nacos/issues/16097

    The client keeps no local copy of what it reads, so it takes no `storage`.

    Entering connects to a server and starts reading the followed prompts in the background. Leaving ends every
    subscription and closes the connection. Background failures are logged and retried, never raised into the
    block.

    Calling a method outside the block raises RuntimeError. One block may be open at a time: entering the client
    while it is open raises RuntimeError, and entering it again after its block has left reconnects.
    """

    def __init__(self, *, namespace: str = "", **kwargs: Unpack[ConnectionArgs]) -> None:
        """Validate the arguments; nothing connects until the client is entered.

        Args:
            namespace: The namespace id, empty (the default) for the public one; letters, digits and `_-.:` only.
            **kwargs: The arguments every client takes; see `ConnectionArgs`.

        Raises:
            ValueError: An argument is missing, unknown, of the wrong type or out of range; `storage`, which
                other clients take, is unknown here.
        """
        self._settings = Settings.from_connection_args(namespace, **kwargs)
        self._entry = SingleEntry("PromptClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect and start the background work.

        Raises:
            UnavailableError: No server was ready within the timeout.
            AuthError: The server refused the credentials.
            ServerError: The login failed otherwise.
            RuntimeError: The client is open already.
        """
        settings = self._settings
        namespace = settings.namespace or PUBLIC_NAMESPACE
        async with AsyncExitStack() as stack:
            stack.enter_context(self._entry)
            stack.callback(setattr, self, "_open", None)
            rpc = await stack.enter_async_context(open_remote("ai", settings, handle=_handle))
            subscriptions = Polled(
                partial(query, rpc, namespace),
                action="read the followed prompts",
                backoff=settings.backoff,
                timeout=settings.timeout,
            )
            self._open = _Open(rpc, namespace, subscriptions)
            stack.callback(subscriptions.close)
            await stack.enter_async_context(background(each_session, rpc, subscriptions.serve))
            self._stack = stack.pop_all()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self._stack.__aexit__(exc_type, exc, traceback)

    async def get(self, key: str, *, version: str | None = None, label: str | None = None) -> Prompt | None:
        """Return a version of a prompt, asking the server each time.

        Without `version` and `label` it is the latest. A label that the prompt does not have is not an error:
        the server answers with the latest; see
        alibaba/nacos@3.3.1:ai/src/main/java/com/alibaba/nacos/ai/service/prompt/PromptOperationServiceImpl.java:1014
        So both may not be given.

        Args:
            key: The key of the prompt.
            version: The version to read.
            label: The label whose version to read, such as `prod`.

        Returns:
            The prompt, or None when the server answers that there is none to read: the key or the version does
            not exist, the version is not online, or the account may not see the prompt.

        Raises:
            ValueError: An argument is blank, or both `version` and `label` are given.
            UnavailableError: No server answered.
            AuthError: The server refused the permission.
            UnsupportedError: The server has no Prompt registry, as before Nacos 3.2.
            ServerError: The server answered with another failure.
        """
        wanted = _query(key, version, label)
        opened = self._opened
        return await query(opened.rpc, opened.namespace, wanted)

    def subscribe(
        self, key: str, *, version: str | None = None, label: str | None = None
    ) -> AbstractAsyncContextManager[AsyncIterator[Prompt | None]]:
        """Follow a version of a prompt while the context is open.

        The server pushes nothing of a prompt, so the client reads it every 10 seconds. The iterator yields the
        current value first, then each value that differs from the last one, and None while `get` would return
        None. A reader that falls behind skips to the latest value. The iteration ends when the client closes. A
        wait for the next value that is cancelled, as by a timeout, loses nothing, and the iteration goes on.

        Subscriptions of one key, version and label share their reads. A read that fails is retried in the
        background, and the iteration keeps the last value meanwhile. If the client reconnects to a server
        without a Prompt registry, the iteration raises.

        Args:
            key: The key of the prompt.
            version: The version to follow; see `get`.
            label: The label to follow, whichever version it names at each read; see `get`.

        Raises:
            ValueError: An argument is blank, or both `version` and `label` are given, on calling.
            UnavailableError: On entering, no server answered within the timeout.
            AuthError: On entering, the server refused the permission.
            UnsupportedError: On entering, the server has no Prompt registry, as before Nacos 3.2; while
                iterating, the client reconnected to such a server.
            ServerError: On entering, the server answered with another failure.
        """
        return self._opened.subscriptions.subscribe(_query(key, version, label))

    async def is_healthy(self) -> bool:
        """Return whether a server answers a health check within the timeout."""
        return await is_healthy(self._opened.rpc, "ai")

    def __repr__(self) -> str:
        return f"PromptClient(namespace={self._settings.namespace!r})"

    @property
    def _opened(self) -> _Open:
        if self._open is None:
            raise RuntimeError("PromptClient works only inside its async with block")
        return self._open


def _query(key: str, version: str | None, label: str | None) -> PromptQuery:
    if version is not None and label is not None:
        raise ValueError("Pass `version` or `label`, not both")
    return msgspec.convert({"key": key, "version": version, "label": label}, PromptQuery)


async def _handle(request: Request[Any]) -> Response | None:
    # The server pushes nothing of the Prompt registry.
    return None
