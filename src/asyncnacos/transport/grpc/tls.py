"""The gRPC form of the TLS settings: channel credentials and options."""

import grpc

from ..tls import TLS

__all__ = ["channel_credentials", "channel_options"]


def channel_credentials(tls: TLS) -> grpc.ChannelCredentials:
    """Return the credentials of a secure channel that verifies the server and presents the client certificate."""
    return grpc.ssl_channel_credentials(root_certificates=tls.ca, private_key=tls.key, certificate_chain=tls.cert)


def channel_options(tls: TLS) -> tuple[tuple[str, str], ...]:
    """Return the channel options that go with `channel_credentials`."""
    if tls.server_name is None:
        return ()

    return (("grpc.ssl_target_name_override", tls.server_name),)
