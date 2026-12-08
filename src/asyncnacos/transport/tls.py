"""TLS, the certificates and trust settings of the gRPC channels and the HTTP requests."""

import os
import ssl
from pathlib import Path

__all__ = ["TLS"]


class TLS:
    """The TLS settings shared by the gRPC channels and the HTTP transport.

    The server certificate is always verified. The PEM files are read once, when the settings are made, into the
    bytes of the gRPC channels and the SSL context of the HTTP requests, so that no connection reads a file and
    both transports use the same certificates. A change to the files later has no effect: to rotate a certificate,
    make new settings and a new client with them.

    Attributes:
        ca: The PEM certificates of the authorities that sign the server certificate, or None for the default roots:
            those that gRPC bundles for the gRPC channels, and the system ones for the HTTP requests.
        cert: The PEM client certificate chain, for servers that require mutual TLS, or None.
        key: The PEM private key of `cert`, or None.
        server_name: The name to check in the server certificate instead of the host being connected to, or None.
        ssl_context: The context of the HTTP requests, which trusts `ca` and presents `cert` with `key`.
    """

    def __init__(
        self,
        *,
        ca: str | os.PathLike[str] | None = None,
        cert: str | os.PathLike[str] | None = None,
        key: str | os.PathLike[str] | None = None,
        server_name: str | None = None,
    ) -> None:
        """Read the PEM files and build the SSL context of the HTTP requests.

        Args:
            ca: The PEM file of the certificate authorities, or None for the default roots.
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
