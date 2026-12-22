from typing import Any

import pytest

from asyncnacos.core.args import Settings
from asyncnacos.transport.servers import AddressServer, StaticServers
from asyncnacos.utils.backoff import Backoff


def test_address_strings_become_static_servers_and_the_defaults_are_filled_in() -> None:
    settings = Settings.from_args(servers=["h1:8848", "h2"])

    assert settings == Settings(servers=settings.servers)
    assert repr(settings.servers) == repr(StaticServers(["h1:8848", "h2"]))
    assert (settings.namespace, settings.timeout, settings.backoff, settings.grpc_port_offset) == (
        "",
        3.0,
        Backoff(),
        1000,
    )
    assert (settings.auth, settings.tls, settings.storage, settings.http, settings.context_path) == (
        None,
        None,
        None,
        None,
        "/nacos",
    )


def test_the_grpc_port_offset_may_be_negative() -> None:
    assert Settings.from_args(servers=["h:31848"], grpc_port_offset=-1000).grpc_port_offset == -1000


def test_a_server_source_is_kept_as_given() -> None:
    source = AddressServer("http://address/nacos/serverlist")

    settings = Settings.from_args(servers=source, namespace="dev:1", context_path="")

    assert (settings.servers, settings.namespace, settings.context_path) == (source, "dev:1", "")


@pytest.mark.parametrize(
    ("arguments", "match"),
    [
        pytest.param({}, "missing required field `servers`", id="no-servers"),
        pytest.param({"servers": "h:8848"}, r"\$\.servers", id="one-string"),
        pytest.param({"servers": []}, "at least one address", id="no-address"),
        pytest.param({"servers": ["h:x"]}, "Not a server address", id="bad-address"),
        pytest.param({"servers": ["h"], "timout": 1}, "unknown field `timout`", id="unknown"),
        pytest.param({"servers": ["h"], "timeout": 0}, r"\$\.timeout", id="timeout"),
        pytest.param({"servers": ["h"], "namespace": "a b"}, r"\$\.namespace", id="namespace"),
        pytest.param({"servers": ["h"], "grpc_port_offset": 65536}, r"\$\.grpc_port_offset", id="offset"),
        pytest.param({"servers": ["h"], "grpc_port_offset": -65536}, r"\$\.grpc_port_offset", id="negative-offset"),
        pytest.param({"servers": ["h"], "context_path": "nacos"}, r"\$\.context_path", id="relative-path"),
        pytest.param({"servers": ["h"], "context_path": "/nacos/"}, r"\$\.context_path", id="trailing-slash"),
        pytest.param({"servers": ["h"], "auth": "nacos:nacos"}, "Expected `AuthProvider`", id="auth"),
        pytest.param({"servers": ["h"], "storage": "/tmp"}, "Expected `Storage`", id="storage"),
    ],
)
def test_an_invalid_argument_raises_value_error_naming_it(arguments: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        Settings.from_args(**arguments)


def test_the_arguments_of_a_connection_alone_are_validated_as_the_others() -> None:
    settings = Settings.from_connection_args(servers=["h"], timeout=5.0)

    assert settings == Settings(servers=settings.servers, timeout=5.0)


def test_a_client_of_connection_arguments_may_give_a_namespace_of_its_own_which_is_validated() -> None:
    settings = Settings.from_connection_args("dev", servers=["h"])

    assert settings == Settings(servers=settings.servers, namespace="dev")
    with pytest.raises(ValueError, match=r"\$\.namespace"):
        Settings.from_connection_args("a b", servers=["h"])


@pytest.mark.parametrize(
    ("arguments", "match"),
    [
        pytest.param({"namespace": "dev"}, "unknown field `namespace`", id="namespace"),
        pytest.param({"storage": None}, "unknown field `storage`", id="storage"),
        pytest.param({"timout": 1}, "unknown field `timout`", id="unknown"),
        pytest.param({"timeout": 0}, r"\$\.timeout", id="timeout"),
    ],
)
def test_the_arguments_of_a_connection_alone_take_no_namespace_and_no_storage(
    arguments: dict[str, Any], match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        Settings.from_connection_args(servers=["h"], **arguments)
