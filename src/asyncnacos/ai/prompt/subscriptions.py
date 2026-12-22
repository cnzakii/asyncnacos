"""Subscriptions, the prompts that subscriptions follow, and the read of a prompt."""

from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from asyncnacos.core.shared import SharedEntries
from asyncnacos.exceptions import ServerError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages import prompt as wire
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

from .models import Prompt, PromptQuery, PromptVariable

__all__ = ["REFRESH", "Subscriptions", "query"]

REFRESH = 10.0
"""Seconds between two reads of a followed prompt, as the official client reads it; see
alibaba/nacos@3.3.1:api/src/main/java/com/alibaba/nacos/api/ai/constant/AiConstants.java:167
"""

_NOT_FOUND = 404
# The group of every AI request, for the signers: the server has none for prompts; see
# alibaba/nacos@3.3.1:client/src/main/java/com/alibaba/nacos/client/ai/remote/AiGrpcClient.java:1277
_GROUP = "DEFAULT_GROUP"


async def query(rpc: Rpc, namespace: str, wanted: PromptQuery, *, session: Session | None = None) -> Prompt | None:
    """Read a prompt from the server; None when the server answers that there is none to read.

    Args:
        rpc: The transport.
        namespace: The namespace of the client.
        wanted: The prompt and which version of it.
        session: The session to read on alone, or None for any; see `Rpc.request`.

    Raises:
        UnavailableError: No server answered.
        AuthError: The server refused the permission.
        ServerError: The server answered with another failure.
    """
    request = wire.QueryPromptRequest(
        namespace_id=namespace, prompt_key=wanted.key, version=wanted.version, label=wanted.label
    )
    resource = Resource(module="ai", namespace=namespace, group=_GROUP, name=wanted.key)
    try:
        response = await rpc.request(request, resource=resource, session=session)
    except ServerError as exc:
        if exc.code == _NOT_FOUND:
            return None
        raise
    info = response.prompt_info
    if info is None:
        return None
    return Prompt(
        key=info.prompt_key or wanted.key,
        version=info.version,
        template=info.template or "",
        variables=tuple(
            PromptVariable(name=each.name, default=each.default_value, description=each.description or "")
            for each in info.variables or ()
        ),
    )


class Subscriptions:
    """The followed prompts of a client.

    The server pushes nothing of a prompt, so a followed one is read every `interval` seconds, and on each new
    session; see Reconciler, which also retries the reads that fail. Subscriptions of one key, version and label
    share those reads, which the first of them starts and the last ends; the server holds nothing for them, so
    ending sends nothing. Each read that differs from the value held is published to the subscriptions, a prompt
    that there is none of as None.
    """

    def __init__(
        self, rpc: Rpc, *, namespace: str, backoff: Backoff, timeout: float, interval: float = REFRESH
    ) -> None:
        """Prepare to subscribe; nothing is sent until a subscription starts.

        Args:
            rpc: The transport.
            namespace: The namespace of the requests, `public` for the public one.
            backoff: The delays between failed reads in the background.
            timeout: Seconds that the first subscription of a prompt waits for its first read.
            interval: Seconds between two reads of a followed prompt.
        """
        self._rpc = rpc
        self._namespace = namespace
        self._shared: SharedEntries[PromptQuery, Latest[Prompt | None]] = SharedEntries(
            self,
            action="read the followed prompts",
            release="stop following the prompts",
            backoff=backoff,
            timeout=timeout,
            interval=interval,
        )

    def create(self, key: PromptQuery) -> Latest[Prompt | None]:
        """Return the value of a newly followed prompt; see `EntryLifecycle.create`."""
        return Latest(None)

    async def open(
        self, key: PromptQuery, value: Latest[Prompt | None], settled: Callable[[], Awaitable[None]]
    ) -> None:
        """Wait for the first read of the prompt; see `EntryLifecycle.open`."""
        await settled()

    async def sync(self, session: Session, key: PromptQuery, value: Latest[Prompt | None] | None) -> None:
        """Read a followed prompt on `session` and publish it if it changed; see `EntryLifecycle.sync`."""
        if value is None:
            # The server holds nothing for a reader, so there is nothing to release.
            return
        prompt = await query(self._rpc, self._namespace, key, session=session)
        if prompt != value.value:
            value.publish(prompt)

    @asynccontextmanager
    async def subscribe(self, wanted: PromptQuery) -> AsyncGenerator[AsyncIterator[Prompt | None]]:
        """Follow `wanted` while the block runs; see `PromptClient.subscribe`."""
        async with self._shared.join(wanted) as latest:
            yield aiter(latest)

    async def serve(self, session: Session) -> None:
        """Read the followed prompts on `session` until cancelled."""
        await self._shared.serve(session)

    def close(self) -> None:
        """End the iteration of every subscription, as the client closes."""
        for latest in self._shared.values():
            latest.close()
