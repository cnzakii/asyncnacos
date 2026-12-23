import signal
import subprocess
import sys
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from typing import Any

import msgspec
import pytest
from support.fake_config import md5
from support.fake_nacos import PORT_OFFSET, FakeNacos, client_args

from asyncnacos.config import ConfigDraft, ConfigItem
from asyncnacos.protocol import Request, Response
from asyncnacos.protocol.messages.config import (
    ConfigBatchListenRequest,
    ConfigChangeBatchListenResponse,
    ConfigFuzzyWatchRequest,
    ConfigFuzzyWatchResponse,
    ConfigPublishRequest,
    ConfigPublishResponse,
    ConfigQueryRequest,
    ConfigQueryResponse,
    ConfigRemoveRequest,
    ConfigRemoveResponse,
)
from asyncnacos.protocol.messages.connection import HealthCheckRequest
from asyncnacos.sync import SyncConfigClient

# Watches until Ctrl+C, then says how the interrupt reached it.
_WATCH_UNTIL_INTERRUPTED = """
import faulthandler
import signal
import sys
from asyncnacos.sync import SyncConfigClient

# A process started in the background of a shell ignores SIGINT unless it restores the handler of Python.
signal.signal(signal.SIGINT, signal.default_int_handler)

try:
    with SyncConfigClient(servers=[sys.argv[1]], grpc_port_offset=int(sys.argv[2]), timeout=5.0) as client:
        with client.watch("d") as values:
            for _ in values:
                # From here the interrupt is due; a process that hangs prints where each of its threads is, then
                # exits, however long a loaded machine took to start it.
                faulthandler.dump_traceback_later(15, exit=True)
                print("watching", flush=True)
except KeyboardInterrupt:
    print("interrupted", flush=True)
"""


def _query(request: ConfigQueryRequest, headers: Mapping[str, str]) -> Response:
    return ConfigQueryResponse(content="a: 1", md5=md5("a: 1"), content_type="yaml")


def _listen(request: ConfigBatchListenRequest, headers: Mapping[str, str]) -> Response:
    return ConfigChangeBatchListenResponse()


def test_methods_block_until_the_server_answers_and_return_what_the_async_client_returns(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _query)
    nacos.handle(ConfigPublishRequest, lambda request, headers: ConfigPublishResponse())

    with SyncConfigClient(**client_args(nacos)) as client:
        client.publish("d", "a: 1", group="g")
        item = client.get("d", group="g")

    published = [item.message for item in nacos.received if isinstance(item.message, ConfigPublishRequest)]
    assert item == ConfigItem(data_id="d", group="g", content="a: 1", md5=md5("a: 1"), type="yaml")
    assert [(request.data_id, request.group, request.content) for request in published] == [("d", "g", "a: 1")]


class _Upper:
    """A filter that publishes in capitals and reads in lower case."""

    def on_publish(self, draft: ConfigDraft) -> ConfigDraft:
        return msgspec.structs.replace(draft, content=draft.content.upper())

    def on_read(self, item: ConfigItem) -> ConfigItem:
        return msgspec.structs.replace(item, content=item.content.lower())


def test_a_publish_passes_every_argument_and_the_filters_on(nacos: FakeNacos) -> None:
    nacos.handle(ConfigPublishRequest, lambda request, headers: ConfigPublishResponse())

    with SyncConfigClient(filters=[_Upper()], app_name="orders", **client_args(nacos, namespace="ns")) as client:
        client.publish("d", "a: 1", group="g", type="yaml", cas_md5="abc")

    (request,) = [item.message for item in nacos.received if isinstance(item.message, ConfigPublishRequest)]
    assert msgspec.structs.replace(request, request_id="") == ConfigPublishRequest(
        data_id="d",
        group="g",
        tenant="ns",
        content="A: 1",
        cas_md5="abc",
        addition_map={"type": "yaml", "encryptedDataKey": "", "appName": "orders"},
    )


def test_breaking_out_of_a_watch_and_leaving_it_stops_listening_on_the_server(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _query)
    nacos.handle(ConfigBatchListenRequest, _listen)

    with SyncConfigClient(**client_args(nacos)) as client:
        with client.watch("d") as values:
            for value in values:
                first = value
                break
        listens = [item.message.listen for item in nacos.received if isinstance(item.message, ConfigBatchListenRequest)]

    assert (first.content if first else None, listens[0], listens[-1]) == ("a: 1", True, False)


def test_a_method_outside_the_block_raises_runtime_error(nacos: FakeNacos) -> None:
    client = SyncConfigClient(**client_args(nacos))
    with pytest.raises(RuntimeError, match="SyncConfigClient works only inside its with block"):
        client.get("d")
    with client:
        pass

    with pytest.raises(RuntimeError, match="SyncConfigClient works only inside its with block"):
        client.watch("d")


@pytest.mark.skipif(sys.platform == "win32", reason="Windows cannot send SIGINT to one process")
def test_ctrl_c_in_a_watch_reaches_the_caller_as_keyboard_interrupt_and_closes_the_client(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _query)
    nacos.handle(ConfigBatchListenRequest, _listen)
    command = [sys.executable, "-c", _WATCH_UNTIL_INTERRUPTED, str(nacos.address), str(PORT_OFFSET)]

    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            assert process.stdout is not None
            watching = process.stdout.readline()
            process.send_signal(signal.SIGINT)
            out, err = process.communicate(timeout=30)
        finally:
            process.kill()

    # gRPC may log about the fork that started the process, so only a traceback counts on stderr.
    assert (watching, out, process.returncode, "Traceback" in err) == ("watching\n", "interrupted\n", 0, False), err


def _leave(context: AbstractContextManager[object]) -> None:
    with context:
        pass


@pytest.mark.parametrize(
    ("call", "sent", "fields"),
    [
        pytest.param(
            lambda client: client.remove("d", group="g"),
            ConfigRemoveRequest,
            {"data_id": "d", "group": "g"},
            id="remove",
        ),
        pytest.param(
            lambda client: _leave(client.watch("d", group="g")),
            ConfigQueryRequest,
            {"data_id": "d", "group": "g"},
            id="watch",
        ),
        pytest.param(
            lambda client: _leave(client.fuzzy_watch("d*", group_pattern="g*")),
            ConfigFuzzyWatchRequest,
            {"group_key_pattern": "public>>g*>>d*"},
            id="fuzzy-watch",
        ),
        pytest.param(lambda client: client.is_healthy(), HealthCheckRequest, {}, id="is-healthy"),
    ],
)
def test_each_method_sends_the_request_of_its_async_counterpart(
    nacos: FakeNacos, call: Callable[[SyncConfigClient], object], sent: type[Request[Any]], fields: dict[str, str]
) -> None:
    nacos.handle(ConfigQueryRequest, _query)
    nacos.handle(ConfigBatchListenRequest, _listen)
    nacos.handle(ConfigRemoveRequest, lambda request, headers: ConfigRemoveResponse())
    nacos.handle(ConfigFuzzyWatchRequest, lambda request, headers: ConfigFuzzyWatchResponse())

    with SyncConfigClient(**client_args(nacos)) as client:
        call(client)

    message = next(item.message for item in nacos.received if isinstance(item.message, sent))
    assert {name: getattr(message, name) for name in fields} == fields


def test_repr_names_the_async_client() -> None:
    assert repr(SyncConfigClient(servers=["127.0.0.1"], namespace="dev")) == "SyncConfigClient(namespace='dev')"
