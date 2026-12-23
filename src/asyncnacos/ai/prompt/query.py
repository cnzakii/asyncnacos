"""query, the read of a prompt."""

from asyncnacos.exceptions import ServerError
from asyncnacos.protocol import Resource
from asyncnacos.protocol.messages import prompt as wire
from asyncnacos.transport.rpc import Rpc, Session

from .models import Prompt, PromptQuery, PromptVariable

__all__ = ["query"]

_NOT_FOUND = 404
# The group of every AI request, for the signers: the server has none for prompts; see
# alibaba/nacos@3.3.1:client/src/main/java/com/alibaba/nacos/client/ai/remote/AiGrpcClient.java:1277
_GROUP = "DEFAULT_GROUP"


async def query(rpc: Rpc, namespace: str, wanted: PromptQuery, session: Session | None = None) -> Prompt | None:
    """Read a prompt from the server; None when the server answers that there is none to read.

    Args:
        rpc: The transport.
        namespace: The namespace of the client.
        wanted: The prompt and which version of it.
        session: The session to read on alone, or None for any; see `Rpc.request`.

    Raises:
        UnavailableError: No server answered.
        AuthError: The server refused the permission.
        UnsupportedError: The server has no Prompt registry.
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
