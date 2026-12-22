"""Module and Resource: which service a request belongs to and what it acts on, and the public namespace."""

from typing import Literal

import msgspec

__all__ = ["PUBLIC_NAMESPACE", "Module", "Resource"]

PUBLIC_NAMESPACE = "public"
"""The id of the public namespace, which the server also takes for the empty one."""

Module = Literal["config", "naming", "lock", "ai"]
"""A service module; the server tells the connections of each apart by their `module` label."""


class Resource(msgspec.Struct, frozen=True, kw_only=True):
    """What a request acts on, for signers that sign or authorize per resource.

    Attributes:
        module: The service the request belongs to.
        namespace: The namespace, empty for the public one.
        group: The group, empty when the request names none.
        name: The data id, service name, lock key or MCP server name, empty when the request names none.
    """

    module: Module
    namespace: str = ""
    group: str = ""
    name: str = ""
