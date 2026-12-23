"""The models of the MCP registry: an MCP server as Nacos describes it, its endpoints, and the key of a server."""

from typing import Annotated, Any

import msgspec

__all__ = ["McpEndpoint", "McpServerInfo", "ServerKey", "ServerName", "Version"]

# The rule of the server, alibaba/nacos@3.3.1:common/src/main/java/com/alibaba/nacos/common/paramcheck/ParamCheckRule.java:70-72
ServerName = Annotated[str, msgspec.Meta(pattern=r"\A[a-zA-Z0-9_/.-]+\Z", max_length=128)]
"""The name of an MCP server: not blank, at most 128 ASCII letters, digits and `-_/.`, as the server requires; it
publishes none of more than 50."""

# The server takes any version, but keeps the definition as a configuration whose data id holds it, and cannot read
# back one that breaks the rule of data ids, such as `1.0.0+build`; see ParamCheckRule.java:36
Version = Annotated[str, msgspec.Meta(pattern=r"\A[A-Za-z0-9_.:-]+\Z")]
"""A version of an MCP server: not blank, ASCII letters, digits and `_-.:`."""


class ServerKey(msgspec.Struct, frozen=True, kw_only=True, order=True):
    """The identity of an MCP server within the namespace of a client.

    Attributes:
        name: The name.
        version: The version, or None for whichever the server holds as the latest.
    """

    name: ServerName
    version: Version | None = None


class McpEndpoint(msgspec.Struct, frozen=True, kw_only=True):
    """One address that an MCP server is reached at.

    Attributes:
        scheme: `http` or `https`: what Nacos says, else `https` for the ports 443 and 8443 and `http` otherwise.
        host: The host, an IP address or a name.
        port: The port.
        path: The path of the MCP endpoint, such as `/mcp`.
        headers: Descriptions of the headers that a client sends, as Nacos returns them: not their values.
    """

    scheme: str
    host: str
    port: int
    path: str = ""
    headers: tuple[dict[str, Any], ...] = ()

    @property
    def url(self) -> str:
        """The URL to connect to, with an IPv6 host in brackets."""
        host = f"[{self.host}]" if ":" in self.host else self.host
        path = self.path if not self.path or self.path.startswith("/") else f"/{self.path}"
        return f"{self.scheme}://{host}:{self.port}{path}"


class McpServerInfo(msgspec.Struct, frozen=True, kw_only=True):
    """One version of an MCP server, as Nacos describes it.

    Attributes:
        name: The name.
        version: The version.
        description: What the server is for.
        transport: The MCP transport that clients connect with: `streamable-http` or `sse`, or what Nacos calls
            another, such as `stdio`.
        tools: The tools, each the JSON object of the MCP protocol as Nacos returns it.
        enabled: Whether the MCP server, with all its versions, is switched on in Nacos. One that is switched off
            is returned all the same, with its tools and endpoints, so check it before connecting.
        disabled_tools: The names of the tools that are switched off in Nacos, which `tools` holds all the same.
        endpoints: Where to connect: the frontend endpoints of the definition if it has any, else the addresses
            that the running processes registered. They are sorted by address, since the server orders them
            differently from one answer to the next.
    """

    name: str
    version: str
    description: str = ""
    transport: str = ""
    tools: tuple[dict[str, Any], ...] = ()
    enabled: bool = True
    disabled_tools: frozenset[str] = frozenset()
    endpoints: tuple[McpEndpoint, ...] = ()
