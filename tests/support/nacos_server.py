"""NacosServer, the real server that the integration tests run against, and what its releases get wrong."""

import json
from collections.abc import Mapping, Sequence

import httpx
import msgspec

from asyncnacos.exceptions import ServerError
from asyncnacos.transport.address import Address

__all__ = ["NacosServer", "PromptAdmin", "read_too_early"]

_TOO_EARLY = ("MCP serving Manifest does not match lifecycle desired state", "MCP Server content does not exist")


def read_too_early(error: ServerError) -> bool:
    """Return whether `error` is the failure of a 3.3.1 server that read an MCP server before its cache had it.

    The server now and then answers so a publish that it carried out, and a read that follows one at once; see
    alibaba/nacos@3.3.1:ai/src/main/java/com/alibaba/nacos/ai/service/mcp/McpLifecycleOperationService.java:1272
    """
    return error.code == 500 and error.message.startswith(_TOO_EARLY)


class NacosServer(msgspec.Struct, frozen=True, kw_only=True):
    """The server under test.

    Attributes:
        address: Its HTTP address; gRPC listens 1000 ports above.
        username: The administrator.
        password: The password of the administrator, which a 3.x server needs for every request.
        version: The major version, 2 or 3.
        release: The full version, such as (3, 3, 1).
    """

    address: Address
    username: str
    password: str
    version: int
    release: tuple[int, ...]


class PromptAdmin(msgspec.Struct, frozen=True):
    """Changes the prompts of a server of Nacos 3.2 or later through its admin API, in the public namespace."""

    server: NacosServer

    def publish(self, key: str, version: str, template: str, variables: Sequence[Mapping[str, str]] = ()) -> None:
        """Put a new version online and make it the latest."""
        draft = {"promptKey": key, "targetVersion": version, "template": template}
        if variables:
            draft["variables"] = json.dumps(list(variables))
        self._send("POST", "/draft", draft)
        self._send("POST", "/force-publish", {"promptKey": key, "version": version, "updateLatestLabel": "true"})

    def label(self, key: str, label: str, version: str) -> None:
        """Point a label to an online version."""
        self._send("PUT", "/label", {"promptKey": key, "label": label, "version": version})

    def offline(self, key: str, version: str) -> None:
        """Take a version offline."""
        self._send("POST", "/offline", {"promptKey": key, "version": version})

    def _send(self, method: str, path: str, data: Mapping[str, str]) -> None:
        base = f"http://{self.server.address}/nacos/v3"
        login = {"username": self.server.username, "password": self.server.password}
        token = httpx.post(f"{base}/auth/user/login", data=login).raise_for_status().json()["accessToken"]
        response = httpx.request(
            method, f"{base}/admin/ai/prompt{path}", data=dict(data), headers={"accessToken": token}, timeout=30
        )
        response.raise_for_status()
