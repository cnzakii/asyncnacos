import gc
import threading
import weakref
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager
from pathlib import Path
from typing import Any

import anyio
import pytest
from support.fake_nacos import PORT_OFFSET, FakeNacos
from support.helpers import unanswered
from support.tasks import library_tasks

from asyncnacos import __version__
from asyncnacos.exceptions import NacosError, ProtocolError, UnansweredError, UnavailableError
from asyncnacos.protocol import Request, Response, encode
from asyncnacos.protocol.messages.config import ConfigChangeNotifyRequest, ConfigChangeNotifyResponse
from asyncnacos.protocol.messages.connection import (
    ClientDetectionRequest,
    ClientDetectionResponse,
    ConnectionSetupRequest,
    ConnectResetRequest,
    ConnectResetResponse,
    ErrorResponse,
    HealthCheckRequest,
    HealthCheckResponse,
    ServerCheckRequest,
)
from asyncnacos.protocol.payload import encode_payload
from asyncnacos.transport.grpc import connection as connection_module
from asyncnacos.transport.grpc.connection import Connection, ConnectionSettings, open_connection
from asyncnacos.transport.rpc import PushHandler
from asyncnacos.transport.tls import TLS

pytestmark = pytest.mark.anyio

_DATA = Path(__file__).parents[3] / "data"


def _open(
    fake: FakeNacos, handle: PushHandler = unanswered, labels: Mapping[str, str] | None = None
) -> AbstractAsyncContextManager[Connection]:
    settings = ConnectionSettings(port_offset=PORT_OFFSET, labels=labels or {}, tenant="ns", tls=None, timeout=1.0)
    return open_connection(fake.address, settings, handle)


async def test_the_handshake_checks_the_server_then_sends_the_setup_on_the_stream(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _open(nacos, labels={"module": "config"}) as connection:
            response = await connection.request(HealthCheckRequest(), headers={"k": "v"}, timeout=1.0)

    assert [(type(item.message).__name__, item.via) for item in nacos.received] == [
        ("ServerCheckRequest", "unary"),
        ("ConnectionSetupRequest", "stream"),
        ("HealthCheckRequest", "unary"),
    ]
    assert nacos.received[1].message == ConnectionSetupRequest(
        client_version=f"Nacos-Python-Client:v{__version__}",
        tenant="ns",
        labels={"module": "config"},
        ability_table={"fuzzyWatch": True, "lock": True, "mcp": True},
    )
    assert nacos.received[2].headers == {"k": "v"}
    assert response == HealthCheckResponse()
    assert (connection.id, dict(connection.abilities)) == ("conn-1", nacos.abilities)


async def test_a_server_without_negotiation_is_ready_without_abilities() -> None:
    async with FakeNacos(negotiation=False) as fake:
        with anyio.fail_after(5):
            async with _open(fake) as connection:
                response = await connection.request(HealthCheckRequest(), headers={}, timeout=1.0)

    assert (response, dict(connection.abilities)) == (HealthCheckResponse(), {})


async def test_a_push_is_answered_by_the_handler_with_its_request_id(nacos: FakeNacos) -> None:
    async def answer(request: Request[Any]) -> Response | None:
        return ConfigChangeNotifyResponse()

    with anyio.fail_after(5):
        async with _open(nacos, answer):
            response = await (await nacos.connected()).push(ConfigChangeNotifyRequest(data_id="d"))

    assert response == ConfigChangeNotifyResponse(request_id="push-1")


async def test_a_failing_handler_is_answered_with_an_error(nacos: FakeNacos) -> None:
    async def fail(request: Request[Any]) -> Response | None:
        raise RuntimeError("boom")

    with anyio.fail_after(5):
        async with _open(nacos, fail):
            response = await (await nacos.connected()).push(ConfigChangeNotifyRequest())

    assert response == ErrorResponse(
        result_code=500, error_code=-500, message="Handle server request error", request_id="push-1"
    )


async def test_client_detection_is_answered_without_the_handler(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _open(nacos):
            response = await (await nacos.connected()).push(ClientDetectionRequest())

    assert response == ClientDetectionResponse(request_id="push-1")


async def test_a_connect_reset_is_answered_and_ends_the_connection(nacos: FakeNacos) -> None:
    reset = ConnectResetRequest(server_ip="10.0.0.9", server_port="8848")

    with anyio.fail_after(5):
        async with _open(nacos) as connection:
            response = await (await nacos.connected()).push(reset)
            await connection.wait_closed()

    assert response == ConnectResetResponse(request_id="push-1")
    assert connection.reset == ConnectResetRequest(request_id="push-1", server_ip="10.0.0.9", server_port="8848")


async def test_wait_closed_returns_when_the_server_ends_the_stream(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _open(nacos) as connection:
            (await nacos.connected()).drop()
            await connection.wait_closed()


async def test_a_resolver_that_hangs_fails_the_handshake_within_the_timeout(
    nacos: FakeNacos, monkeypatch: pytest.MonkeyPatch
) -> None:
    released = threading.Event()

    def hang(target: object) -> str:
        released.wait(10)
        return "127.0.0.1"

    monkeypatch.setattr(connection_module, "_local_ip", hang)
    try:
        with anyio.fail_after(5), pytest.raises(UnavailableError, match=r"did not resolve within 1\.0 s"):
            async with _open(nacos):
                raise AssertionError
    finally:
        released.set()

    assert nacos.connections == ()


async def test_a_refused_server_check_fails_the_handshake_and_leaves_no_task(nacos: FakeNacos) -> None:
    nacos.refuse = True

    with anyio.fail_after(5), pytest.raises(UnavailableError, match=r"ServerCheckRequest .* failed: UNAVAILABLE"):
        async with _open(nacos):
            raise AssertionError

    assert nacos.connections == ()
    assert library_tasks() == []


async def test_a_call_cut_by_the_closing_channel_raises_unavailable(nacos: FakeNacos) -> None:
    received = anyio.Event()
    failures: list[NacosError] = []

    async def hang(request: HealthCheckRequest, headers: Mapping[str, str]) -> Response:
        received.set()
        await anyio.sleep_forever()
        raise AssertionError

    async def call(connection: Connection) -> None:
        try:
            await connection.request(HealthCheckRequest(), headers={}, timeout=5.0)
        except NacosError as exc:
            failures.append(exc)

    nacos.handle(HealthCheckRequest, hang)
    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group, _open(nacos) as connection:
            task_group.start_soon(call, connection)
            await received.wait()

    assert [(type(failure), failure.message) for failure in failures] == [
        (UnansweredError, f"HealthCheckRequest to {nacos.address} failed: the connection closed")
    ]


async def test_leaving_normally_waits_for_the_push_being_answered(nacos: FakeNacos) -> None:
    answering = anyio.Event()
    answers: list[Response] = []

    async def answer_slowly(request: Request[Any]) -> Response | None:
        answering.set()
        await anyio.sleep(0.1)
        return ConfigChangeNotifyResponse()

    async def push() -> None:
        answers.append(await server_side.push(ConfigChangeNotifyRequest()))

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group, _open(nacos, answer_slowly):
            server_side = await nacos.connected()
            task_group.start_soon(push)
            await answering.wait()
        await server_side.closed.wait()

    assert answers == [ConfigChangeNotifyResponse(request_id="push-1")]
    assert library_tasks() == []


async def test_an_exception_releases_the_connection_without_waiting_for_a_push(
    nacos: FakeNacos, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A wait for the answer would outlast the time limit below, however slow the machine.
    monkeypatch.setattr(connection_module, "_CLOSE_TIMEOUT", 60.0)
    answering = anyio.Event()

    async def answer_never(request: Request[Any]) -> Response | None:
        answering.set()
        await anyio.sleep_forever()

    async def fail_while_answering() -> None:
        async with _open(nacos, answer_never):
            await (await nacos.connected()).send(ConfigChangeNotifyRequest(request_id="push-1"))
            await answering.wait()
            raise LookupError

    with anyio.fail_after(5), pytest.raises(LookupError):
        await fail_while_answering()
    with anyio.fail_after(5):
        await nacos.connections[0].closed.wait()

    assert "ConfigChangeNotifyResponse" not in nacos.received_types()
    assert library_tasks() == []


@pytest.mark.parametrize("exit_by", ["leaving", "exception", "cancellation"])
async def test_the_stream_is_released_on_exit_without_the_garbage_collector(nacos: FakeNacos, exit_by: str) -> None:
    gc.collect()
    gc.disable()
    try:
        with anyio.fail_after(5), anyio.CancelScope() as scope:
            try:
                # The connection stays referenced, as from the frames of the cancelled tasks of a service.
                async with _open(nacos) as connection:
                    stream = weakref.ref(connection._call)
                    if exit_by == "exception":
                        raise LookupError
                    if exit_by == "cancellation":
                        scope.cancel()
                        await anyio.sleep_forever()
            except LookupError:
                pass
        alive = stream() is not None
    finally:
        gc.enable()

    # A live stream call keeps its TCP connection open, and the server keeps the state of the connection.
    assert not alive


async def test_every_payload_carries_the_local_address_that_reaches_the_server(nacos: FakeNacos) -> None:
    async def answer(request: Request[Any]) -> Response | None:
        return ConfigChangeNotifyResponse()

    with anyio.fail_after(5):
        async with _open(nacos, answer) as connection:
            await (await nacos.connected()).push(ConfigChangeNotifyRequest())
            await connection.request(HealthCheckRequest(), headers={}, timeout=1.0)

    assert [(type(item.message).__name__, item.client_ip) for item in nacos.received] == [
        ("ServerCheckRequest", "127.0.0.1"),
        ("ConnectionSetupRequest", "127.0.0.1"),
        ("ConfigChangeNotifyResponse", "127.0.0.1"),
        ("HealthCheckRequest", "127.0.0.1"),
    ]


async def test_the_channel_ignores_the_proxy_environment(nacos: FakeNacos, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("no_grpc_proxy", "no_proxy", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("grpc_proxy", "http://127.0.0.1:1")

    with anyio.fail_after(5):
        async with _open(nacos) as connection:
            response = await connection.request(HealthCheckRequest(), headers={}, timeout=1.0)

    assert response == HealthCheckResponse()


async def test_an_error_answer_to_the_server_check_fails_the_handshake(nacos: FakeNacos) -> None:
    nacos.handle(ServerCheckRequest, lambda request, headers: ErrorResponse(result_code=500, message="starting"))

    with anyio.fail_after(5), pytest.raises(UnavailableError, match="refused the server check: starting"):
        async with _open(nacos):
            raise AssertionError

    assert nacos.connections == ()


async def test_a_push_that_cannot_be_decoded_is_ignored_and_the_stream_goes_on(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _open(nacos) as connection:
            server_side = await nacos.connected()
            await server_side.send(encode_payload("NoSuchRequest", b"{}", {}, ""))
            response = await server_side.push(ClientDetectionRequest())
            closed = connection.closed

    assert (response, closed) == (ClientDetectionResponse(request_id="push-1"), False)


async def test_a_stream_that_fails_closes_the_connection(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _open(nacos) as connection:
            (await nacos.connected()).drop(error=True)
            await connection.wait_closed()


async def test_a_message_on_the_stream_that_is_not_a_request_is_ignored(nacos: FakeNacos) -> None:
    async def answer(request: Request[Any]) -> Response | None:
        return ConfigChangeNotifyResponse()

    with anyio.fail_after(5):
        async with _open(nacos, answer):
            pushed = await nacos.connected()
            await pushed.send(encode(HealthCheckResponse()))
            response = await pushed.push(ConfigChangeNotifyRequest(data_id="d"))

    assert response == ConfigChangeNotifyResponse(request_id="push-1")


async def test_an_answer_that_is_not_a_response_raises_protocol_error(nacos: FakeNacos) -> None:
    nacos.handle(HealthCheckRequest, lambda request, headers: ServerCheckRequest())

    with anyio.fail_after(5):
        async with _open(nacos) as connection:
            with pytest.raises(ProtocolError, match="answered HealthCheckRequest with a ServerCheckRequest"):
                await connection.request(HealthCheckRequest(), headers={}, timeout=1.0)


async def test_a_tls_connection_trusts_the_given_authority_and_server_name() -> None:
    key, cert = (_DATA / "tls_client.key").read_bytes(), (_DATA / "tls_client.pem").read_bytes()
    tls = TLS(ca=_DATA / "tls_client.pem", server_name="asyncnacos-test")
    settings = ConnectionSettings(port_offset=PORT_OFFSET, labels={}, tenant="ns", tls=tls, timeout=1.0)

    with anyio.fail_after(5):
        async with (
            FakeNacos(tls=(key, cert)) as fake,
            open_connection(fake.address, settings, unanswered) as connection,
        ):
            response = await connection.request(HealthCheckRequest(), headers={}, timeout=1.0)

    assert response == HealthCheckResponse(request_id=response.request_id)


async def test_a_setup_that_the_server_does_not_acknowledge_within_the_timeout_fails_the_handshake(
    nacos: FakeNacos,
) -> None:
    nacos.acknowledge = False

    with anyio.fail_after(5), pytest.raises(UnavailableError, match="did not acknowledge the connection setup"):
        async with _open(nacos):
            raise AssertionError


async def test_a_stream_that_the_server_ends_during_the_setup_fails_the_handshake(nacos: FakeNacos) -> None:
    nacos.acknowledge = False

    async def drop() -> None:
        (await nacos.connected()).drop()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(drop)
            with pytest.raises(UnavailableError, match="closed the stream during the connection setup"):
                async with _open(nacos):
                    raise AssertionError


async def test_a_client_that_cannot_find_its_local_address_connects_without_it(
    nacos: FakeNacos, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unresolved(*args: Any, **kwargs: Any) -> Any:
        raise OSError("no route")

    with anyio.fail_after(5):
        with monkeypatch.context() as patch:
            patch.setattr(connection_module.socket, "getaddrinfo", unresolved)
            async with _open(nacos) as connection:
                response = await connection.request(HealthCheckRequest(), headers={}, timeout=1.0)

    assert (response, {item.client_ip for item in nacos.received}) == (HealthCheckResponse(), {""})


async def test_an_answer_to_a_push_whose_stream_has_ended_is_dropped(
    nacos: FakeNacos, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("DEBUG", logger="asyncnacos")
    opened: list[Connection] = []

    async def answer_late(request: Request[Any]) -> Response | None:
        server_side = await nacos.connected()
        server_side.drop()
        await server_side.closed.wait()
        # The server answers this after it has ended the stream, so the client knows of the end by then.
        await opened[0].request(HealthCheckRequest(), headers={}, timeout=1.0)
        return ConfigChangeNotifyResponse()

    with anyio.fail_after(5):
        async with _open(nacos, answer_late) as connection:
            opened.append(connection)
            await (await nacos.connected()).send(ConfigChangeNotifyRequest())
            await connection.wait_closed()

    assert "Could not send a ConfigChangeNotifyResponse" in caplog.text
