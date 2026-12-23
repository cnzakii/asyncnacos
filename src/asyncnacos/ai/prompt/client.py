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
    """A read-only client for the Prompt registry of Nacos. Needs Nacos 3.2.

    It does not publish prompts or fill in templates. Prompts are private by default: with authentication on, a
    read-only account may get None for a prompt that exists; see https://github.com/alibaba/nacos/issues/16097

    The client works only inside its `async with` block; outside it, methods raise RuntimeError. You can enter it
    again after the block has ended. The client reconnects by itself, restores its subscriptions and logs background
    errors.

    Calling Nacos or entering a block can raise UnavailableError, UnansweredError, AuthError or ServerError; see
    `asyncnacos.exceptions`.
    """

    def __init__(self, *, namespace: str = "", **kwargs: Unpack[ConnectionArgs]) -> None:
        """Check the arguments. The client connects when its block starts.

        Args:
            namespace: The namespace id. Empty means the public namespace.
            **kwargs: See `ConnectionArgs`. There is no `storage`.

        Raises:
            ValueError: An argument is missing, unknown or invalid.
        """
        self._settings = Settings.from_connection_args(namespace, **kwargs)
        self._entry = SingleEntry("PromptClient")
        self._open: _Open | None = None
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        """Connect to a server, within the timeout.

        Raises:
            RuntimeError: The client is already open.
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
        """Read a prompt: the given version, the version of a label, or the latest.

        A label that the prompt does not have also gives the latest version, without an error. When the latest
        version is taken offline, Nacos 3.3 makes another one the latest; Nacos 3.2 returns None until a new version
        is published.

        Args:
            key: The key of the prompt.
            version: The version.
            label: The label, such as `prod`. Not together with `version`.

        Returns:
            The prompt, or None if it does not exist, is offline or is not visible to the account.

        Raises:
            ValueError: An argument is blank, or both `version` and `label` are given.
            UnsupportedError: The server is older than Nacos 3.2.
        """
        wanted = _query(key, version, label)
        opened = self._opened
        return await query(opened.rpc, opened.namespace, wanted)

    def subscribe(
        self, key: str, *, version: str | None = None, label: str | None = None
    ) -> AbstractAsyncContextManager[AsyncIterator[Prompt | None]]:
        """Follow a prompt while the `async with` block runs.

        The client checks Nacos every 10 seconds; if a check fails, you keep the last value. The iterator yields the
        current value, then the new one after each change. It yields None while `get` would return None. A slow
        reader skips to the latest value. The iteration ends when the client closes. A timeout around `anext` ends
        only that wait and loses nothing.

        Args:
            key: The key of the prompt.
            version: See `get`.
            label: See `get`. If the label moves, you get its new version.

        Raises:
            ValueError: An argument is blank, or both `version` and `label` are given.
            UnsupportedError: The server is older than Nacos 3.2. Also raised while iterating, after a reconnection
                to such a server.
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
    # The server answers a label that the prompt does not have with the latest version; see
    # alibaba/nacos@3.3.1:ai/src/main/java/com/alibaba/nacos/ai/service/prompt/PromptOperationServiceImpl.java:1014
    if version is not None and label is not None:
        raise ValueError("Pass `version` or `label`, not both")
    return msgspec.convert({"key": key, "version": version, "label": label}, PromptQuery)


async def _handle(request: Request[Any]) -> Response | None:
    # The server pushes nothing of the Prompt registry.
    return None
