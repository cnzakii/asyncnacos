from pathlib import Path

import grpc

from asyncnacos.transport.grpc.tls import channel_credentials, channel_options
from asyncnacos.transport.tls import TLS

_CA = Path(__file__).parents[3] / "data" / "tls_client.pem"


def test_channel_credentials_carry_the_pem_material() -> None:
    assert isinstance(channel_credentials(TLS(ca=_CA)), grpc.ChannelCredentials)


def test_channel_options_override_the_checked_name_only_when_given() -> None:
    assert channel_options(TLS(server_name="nacos.internal")) == (("grpc.ssl_target_name_override", "nacos.internal"),)
    assert channel_options(TLS()) == ()
