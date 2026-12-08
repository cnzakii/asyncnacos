"""FakeConfigServer: the configuration service of a Nacos server, answering the requests of a FakeRpc."""

import hashlib

import anyio

from asyncnacos.exceptions import NacosError, ServerError
from asyncnacos.protocol.messages.config import (
    ConfigBatchListenRequest,
    ConfigChangeBatchListenResponse,
    ConfigContext,
    ConfigQueryRequest,
    ConfigQueryResponse,
)

from .fake_rpc import FakeRpc

__all__ = ["FakeConfigServer", "md5"]


def md5(content: str) -> str:
    """Return the MD5 that Nacos gives a content."""
    return hashlib.md5(content.encode()).hexdigest()


class FakeConfigServer:
    """Stored contents that a FakeRpc serves to queries and batch listens, as a Nacos server does.

    A query of a missing key fails with error 300, and one of a key in `refusing` with its error. A listen answers
    with the keys whose md5 differs from the one sent. While `listening` is not set, a batch listen waits for it
    after being recorded; it is set by default.

    Attributes:
        contents: The content of each stored `(data_id, group)`.
        refusing: The error that every query of a `(data_id, group)` fails with.
        listening: Lets batch listens through.
    """

    def __init__(self, rpc: FakeRpc) -> None:
        self.contents: dict[tuple[str, str], str] = {}
        self.refusing: dict[tuple[str, str], NacosError] = {}
        self.listening = anyio.Event()
        self.listening.set()
        rpc.answer(ConfigQueryRequest, self._query)
        rpc.answer(ConfigBatchListenRequest, self._listen)

    def _query(self, request: ConfigQueryRequest) -> ConfigQueryResponse | NacosError:
        key = (request.data_id or "", request.group or "")
        if key in self.refusing:
            return self.refusing[key]
        content = self.contents.get(key)
        if content is None:
            return ServerError("config data not exist", code=300)
        return ConfigQueryResponse(content=content, md5=md5(content), content_type="yaml")

    async def _listen(self, request: ConfigBatchListenRequest) -> ConfigChangeBatchListenResponse:
        await self.listening.wait()
        changed = [
            ConfigContext(group=context.group, data_id=context.data_id, tenant=context.tenant)
            for context in request.config_listen_contexts
            if self._md5(context.data_id or "", context.group or "") != context.md5
        ]
        return ConfigChangeBatchListenResponse(changed_configs=changed if request.listen else [])

    def _md5(self, data_id: str, group: str) -> str:
        content = self.contents.get((data_id, group))
        return "" if content is None else md5(content)
