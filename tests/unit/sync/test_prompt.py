from collections.abc import Mapping
from typing import Any

from support.fake_nacos import PORT_OFFSET, FakeNacos

from asyncnacos.protocol import Response
from asyncnacos.protocol.messages import prompt as wire
from asyncnacos.protocol.messages.connection import HealthCheckRequest
from asyncnacos.sync import SyncPromptClient


def _client(nacos: FakeNacos, **options: Any) -> SyncPromptClient:
    return SyncPromptClient(servers=[str(nacos.address)], grpc_port_offset=PORT_OFFSET, timeout=2.0, **options)


def _found(request: wire.QueryPromptRequest, headers: Mapping[str, str]) -> Response:
    info = wire.PromptInfo(prompt_key=request.prompt_key, version=request.version or "2.0.0")
    return wire.QueryPromptResponse(prompt_info=info)


def test_get_and_a_subscription_return_what_the_server_holds(nacos: FakeNacos) -> None:
    nacos.handle(wire.QueryPromptRequest, _found)

    with _client(nacos, namespace="ns") as client:
        read = client.get("translator", version="1.0.0")
        client.get("translator", label="prod")
        with client.subscribe("translator", version="1.0.0") as updates:
            next(updates)
        with client.subscribe("translator", label="prod") as updates:
            for prompt in updates:
                first = prompt
                break

    assert (read and read.version, first and first.version) == ("1.0.0", "2.0.0")
    assert [
        (item.message.namespace_id, item.message.version, item.message.label)
        for item in nacos.received
        if isinstance(item.message, wire.QueryPromptRequest)
    ] == [("ns", "1.0.0", None), ("ns", None, "prod"), ("ns", "1.0.0", None), ("ns", None, "prod")]


def test_is_healthy_asks_the_server(nacos: FakeNacos) -> None:
    with _client(nacos) as client:
        healthy = client.is_healthy()

    assert (healthy, HealthCheckRequest.__name__ in nacos.received_types()) == (True, True)


def test_repr_names_the_async_client() -> None:
    client = SyncPromptClient(servers=["127.0.0.1"], namespace="dev")

    assert repr(client) == "SyncPromptClient(namespace='dev')"
