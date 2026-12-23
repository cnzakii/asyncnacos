"""Address, the location of a Nacos server."""

import contextlib
import ipaddress
from urllib.parse import urlsplit

import msgspec

__all__ = ["DEFAULT_PORT", "Address"]

DEFAULT_PORT = 8848


class Address(msgspec.Struct, frozen=True, order=True):
    """The host and HTTP port of a Nacos server. The gRPC port is derived from the HTTP port."""

    host: str
    port: int = DEFAULT_PORT

    @classmethod
    def parse(cls, text: str, *, default_port: int = DEFAULT_PORT) -> "Address":
        """Parse `host`, `host:port`, `[ipv6]:port` or a bare IP address.

        Args:
            text: The address.
            default_port: The port to use if `text` has none.

        Raises:
            ValueError: The text is not an address.
        """
        text = text.strip()
        # urlsplit drops tabs and newlines and keeps other whitespace in the host, so neither reaches it.
        if any(char.isspace() or not char.isprintable() for char in text):
            raise ValueError(f"Not a server address: {text!r}")
        with contextlib.suppress(ValueError):
            # A bare IP literal, which is the only way to give an IPv6 address without brackets.
            return cls(str(ipaddress.ip_address(text)), default_port)
        try:
            parts = urlsplit(f"//{text}")
            port = parts.port
        except ValueError as exc:
            raise ValueError(f"Not a server address: {text!r}") from exc
        if not parts.hostname or parts.username is not None or parts.path or parts.query or parts.fragment:
            raise ValueError(f"Not a server address: {text!r}")
        if port == 0:
            raise ValueError(f"Not a server address: {text!r}")
        return cls(parts.hostname, port or default_port)

    def __str__(self) -> str:
        host = f"[{self.host}]" if ":" in self.host else self.host
        return f"{host}:{self.port}"
