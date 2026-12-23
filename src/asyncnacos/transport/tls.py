"""TLS, the certificates and trust settings of the gRPC and HTTP connections."""

import os
import ssl
from pathlib import Path

__all__ = ["TLS"]


class TLS:
    """TLS settings for gRPC and HTTP connections. The server certificate is always verified.

    The PEM files are read once, when you create this object. Later changes to the files have no effect. To rotate a
    certificate, create a new `TLS` and a new client that uses it.

    Attributes:
        ca: The PEM certificates of the authorities to trust. None means the default roots: those bundled with gRPC
            for gRPC connections, and those of the system for HTTP.
        cert: The PEM client certificate chain, for servers that require mutual TLS, or None.
        key: The PEM private key of `cert`, or None.
        server_name: The name to check in the server certificate. None means the host being connected to.
        ssl_context: The SSL context for HTTP. It trusts `ca` and presents `cert`.
    """

    def __init__(
        self,
        *,
        ca: str | os.PathLike[str] | None = None,
        cert: str | os.PathLike[str] | None = None,
        key: str | os.PathLike[str] | None = None,
        server_name: str | None = None,
    ) -> None:
        """Read the PEM files.

        Args:
            ca: The PEM file of the authorities to trust, or None for the default roots.
            cert: The PEM file of the client certificate chain, or None.
            key: The PEM file of the private key of `cert`, or None.
            server_name: The name to check in the server certificate, or None for the host being connected to.

        Raises:
            ValueError: Only one of `cert` and `key` is given.
            OSError: A file cannot be read.
            ssl.SSLError: A file does not hold PEM certificates or a PEM key, or the key does not match `cert`.
        """
        if (cert is None) != (key is None):
            raise ValueError("TLS needs cert and key together")

        self.ca = _read(ca)
        self.cert = _read(cert)
        self.key = _read(key)
        self.server_name = server_name
        self.ssl_context = ssl.create_default_context(
            cadata=None if self.ca is None else self.ca.decode("ascii", "ignore")
        )
        if cert is not None and key is not None:
            # Python's ssl module loads a client certificate only from files.
            self.ssl_context.load_cert_chain(cert, key)

    def __repr__(self) -> str:
        return f"TLS(ca={self.ca is not None}, client_cert={self.cert is not None}, server_name={self.server_name!r})"


def _read(path: str | os.PathLike[str] | None) -> bytes | None:
    return None if path is None else Path(path).read_bytes()
