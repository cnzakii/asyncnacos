"""FakePromptServer: the Prompt registry of a Nacos server, answering the requests of a FakeRpc."""

from asyncnacos.exceptions import NacosError, ServerError
from asyncnacos.protocol.messages.prompt import PromptInfo, QueryPromptRequest, QueryPromptResponse

from .fake_rpc import FakeRpc

__all__ = ["FakePromptServer"]


class FakePromptServer:
    """What a Nacos 3.3 server holds of prompts, as a query reads them.

    A query answers with the version it names, else with that of its label, else with the latest, which a label
    that does not exist falls back to; it fails with code 404 when there is no such version. Each query first
    fails with the next error of `failures`, if any.

    Attributes:
        versions: The versions of each key.
        labels: The version of each label of each key, `latest` included.
        failures: The errors that the next queries fail with, in order.
    """

    def __init__(self, rpc: FakeRpc) -> None:
        self.versions: dict[str, dict[str, PromptInfo]] = {}
        self.labels: dict[str, dict[str, str]] = {}
        self.failures: list[NacosError] = []
        rpc.answer(QueryPromptRequest, self._query)

    def publish(self, key: str, version: str, template: str = "") -> None:
        """Put a version online and make it the latest."""
        info = PromptInfo(prompt_key=key, version=version, template=template)
        self.versions.setdefault(key, {})[version] = info
        self.label(key, "latest", version)

    def label(self, key: str, label: str, version: str) -> None:
        """Point a label to a version."""
        self.labels.setdefault(key, {})[label] = version

    def _query(self, request: QueryPromptRequest) -> QueryPromptResponse | NacosError:
        if self.failures:
            return self.failures.pop(0)
        key = request.prompt_key or ""
        labels = self.labels.get(key, {})
        version = request.version or labels.get(request.label or "") or labels.get("latest", "")
        info = self.versions.get(key, {}).get(version)
        if info is None:
            return ServerError(f"Prompt not found: {key}", code=404)
        return QueryPromptResponse(prompt_info=info)
