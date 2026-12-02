"""NacosServer, the real server that the integration tests run against."""

import msgspec

from asyncnacos.transport.address import Address

__all__ = ["NacosServer"]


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
