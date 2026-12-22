"""NacosServer, the real server that the integration tests run against, and what its releases get wrong."""

import msgspec

from asyncnacos.exceptions import ServerError
from asyncnacos.transport.address import Address

__all__ = ["NacosServer", "read_too_early"]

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
