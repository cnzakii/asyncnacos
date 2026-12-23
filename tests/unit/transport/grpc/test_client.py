import logging
import socket
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager, aclosing
from typing import Any

import anyio
import pytest
from support.fake_nacos import PORT_OFFSET, FakeNacos
from support.helpers import FAST, unanswered
from support.tasks import library_tasks, wait_all_tasks_blocked

from asyncnacos.exceptions import AuthError, NacosError, ServerError, UnansweredError, UnavailableError
from asyncnacos.protocol import Request, Resource, Response
from asyncnacos.protocol.messages.config import (
    ConfigChangeNotifyRequest,
    ConfigChangeNotifyResponse,
    ConfigQueryRequest,
    ConfigQueryResponse,
)
from asyncnacos.protocol.messages.connection import (
    ClientDetectionRequest,
    ClientDetectionResponse,
    ConnectResetRequest,
    ConnectResetResponse,
    ErrorResponse,
    HealthCheckRequest,
    HealthCheckResponse,
    ServerCheckRequest,
)
from asyncnacos.transport.address import Address
from asyncnacos.transport.grpc import client as client_module
from asyncnacos.transport.grpc import connect_grpc
from asyncnacos.transport.grpc import connection as connection_module
from asyncnacos.transport.rpc import PushHandler, Rpc, Session
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.latest import Latest

pytestmark = pytest.mark.anyio

_RESOURCE = Resource(module="config", group="g", name="d")


class _Signer:
    def __init__(self) -> None:
        self.refreshed = 0

    def headers(self, resource: Resource) -> Mapping[str, str]:
        return {"accessToken": f"token-for-{resource.name}"}

    def refresh(self) -> None:
        self.refreshed += 1


class _Script:
    """Answers ConfigQueryRequest with the next scripted response, then with an empty success."""

    def __init__(self, *responses: Response) -> None:
        self._responses = list(responses)

    def __call__(self, request: ConfigQueryRequest, headers: Mapping[str, str]) -> Response:
        return self._responses.pop(0) if self._responses else ConfigQueryResponse(content="x")


def _connect(
    servers: Sequence[Address] | Latest[Sequence[Address]],
    *,
    handle: PushHandler = unanswered,
    timeout: float = 2.0,
    keepalive: float = 60.0,
    labels: Mapping[str, str] | None = None,
    signer: _Signer | None = None,
    backoff: Backoff = FAST,
) -> AbstractAsyncContextManager[Rpc]:
    return connect_grpc(
        module="config",
        servers=servers if isinstance(servers, Latest) else Latest(servers),
        handle=handle,
        signer=signer or _Signer(),
        namespace="ns",
        timeout=timeout,
        backoff=backoff,
        keepalive=keepalive,
        port_offset=PORT_OFFSET,
        labels=labels,
    )


def _unused_address() -> Address:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return Address("127.0.0.1", port - PORT_OFFSET)


async def test_labels_always_name_the_sdk_source_and_the_module(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _connect([nacos.address], labels={"AppName": "app", "module": "other"}):
            pass

    assert nacos.connections[0].setup.labels == {
        "AppName": "app",
        "source": "sdk",
        "module": "config",
        "tls.enable": "false",
    }


async def test_request_returns_the_typed_response_and_sends_the_signature(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _Script())

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            response = await rpc.request(ConfigQueryRequest(data_id="d"), resource=_RESOURCE)

    assert response == ConfigQueryResponse(content="x")
    assert nacos.received[-1].headers == {"accessToken": "token-for-d"}


async def test_extra_headers_go_with_the_request_and_the_signature_wins_a_clash(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _Script())
    headers = {"notify": "true", "accessToken": "forged"}

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            await rpc.request(ConfigQueryRequest(data_id="d"), resource=_RESOURCE, headers=headers)

    assert nacos.received[-1].headers == {"notify": "true", "accessToken": "token-for-d"}


async def test_a_failure_raises_server_error_with_the_error_code(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _Script(ConfigQueryResponse(result_code=500, error_code=300, message="missing")))

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            with pytest.raises(ServerError, match="missing") as caught:
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE)

    assert caught.value.code == 300
    assert nacos.received_types().count("ConfigQueryRequest") == 1


async def test_a_refused_permission_raises_auth_error_and_asks_the_signer_to_refresh(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _Script(ErrorResponse(result_code=500, error_code=403, message="no right")))
    signer = _Signer()

    with anyio.fail_after(5):
        async with _connect([nacos.address], signer=signer) as rpc:
            with pytest.raises(AuthError, match="no right"):
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE)

    assert signer.refreshed == 1


async def test_an_unregistered_connection_is_replaced_before_the_request_is_retried(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _Script(ErrorResponse(result_code=500, error_code=301)))

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            response = await rpc.request(ConfigQueryRequest(), resource=_RESOURCE)

    queries = [item.connection_id for item in nacos.received if isinstance(item.message, ConfigQueryRequest)]
    assert response == ConfigQueryResponse(content="x")
    assert queries == ["conn-1", "conn-2"]
    with anyio.fail_after(5):
        await nacos.connections[0].closed.wait()


async def test_a_call_cut_by_a_lost_connection_is_retried_on_the_next_one(nacos: FakeNacos) -> None:
    received = anyio.Event()

    async def hang_once(request: ConfigQueryRequest, headers: Mapping[str, str]) -> Response:
        if not received.is_set():
            received.set()
            await anyio.sleep_forever()
        return ConfigQueryResponse(content="again")

    async def drop_when_received() -> None:
        await received.wait()
        nacos.connections[0].drop()

    nacos.handle(ConfigQueryRequest, hang_once)
    with anyio.fail_after(5):
        async with _connect([nacos.address], timeout=3.0) as rpc, anyio.create_task_group() as task_group:
            task_group.start_soon(drop_when_received)
            response = await rpc.request(ConfigQueryRequest(), resource=_RESOURCE)

    assert response == ConfigQueryResponse(content="again")
    assert len(nacos.connections) == 2


async def test_a_request_that_is_not_idempotent_is_not_sent_again_after_its_connection_was_lost(
    nacos: FakeNacos,
) -> None:
    async def drop_and_hang(request: ConfigQueryRequest, headers: Mapping[str, str]) -> Response:
        nacos.connections[0].drop()
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    nacos.handle(ConfigQueryRequest, drop_and_hang)
    with anyio.fail_after(5):
        async with _connect([nacos.address], timeout=3.0) as rpc:
            with pytest.raises(UnansweredError, match="the server may have handled it"):
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE, idempotent=False)
            await nacos.connected(2)

    assert nacos.received_types().count("ConfigQueryRequest") == 1


async def test_a_request_that_is_not_idempotent_is_sent_again_when_the_server_no_longer_knew_the_connection(
    nacos: FakeNacos,
) -> None:
    # The server answers so before it handles the request.
    nacos.handle(ConfigQueryRequest, _Script(ErrorResponse(result_code=500, error_code=301)))

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            response = await rpc.request(ConfigQueryRequest(), resource=_RESOURCE, idempotent=False)

    queries = [item.connection_id for item in nacos.received if isinstance(item.message, ConfigQueryRequest)]
    assert (response, queries) == (ConfigQueryResponse(content="x"), ["conn-1", "conn-2"])


async def test_a_call_from_the_shielded_cleanup_of_a_cancelled_task_is_retried_when_its_connection_is_lost(
    nacos: FakeNacos,
) -> None:
    received = anyio.Event()

    async def hang_once(request: ConfigQueryRequest, headers: Mapping[str, str]) -> Response:
        if not received.is_set():
            received.set()
            await anyio.sleep_forever()
        return ConfigQueryResponse(content="again")

    async def drop_when_received() -> None:
        await received.wait()
        nacos.connections[0].drop()

    nacos.handle(ConfigQueryRequest, hang_once)
    responses: list[Response] = []
    with anyio.fail_after(5):
        async with _connect([nacos.address], timeout=3.0) as rpc, anyio.create_task_group() as task_group:
            task_group.start_soon(drop_when_received)
            with anyio.CancelScope() as scope:
                scope.cancel()
                try:
                    await anyio.sleep_forever()
                finally:
                    # The cancellation that the task received before still counts while this runs.
                    with anyio.CancelScope(shield=True):
                        responses.append(await rpc.request(ConfigQueryRequest(), resource=_RESOURCE))

    assert responses == [ConfigQueryResponse(content="again")]
    assert len(nacos.connections) == 2


async def test_a_request_on_a_session_is_answered_on_it(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _Script())

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc, aclosing(rpc.sessions()) as sessions:
            session = await anext(sessions)
            response = await rpc.request(ConfigQueryRequest(), resource=_RESOURCE, session=session)

    assert response == ConfigQueryResponse(content="x")
    assert [item.connection_id for item in nacos.received if isinstance(item.message, ConfigQueryRequest)] == ["conn-1"]


async def test_a_request_on_a_closed_session_raises_unavailable_without_trying_the_next(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            async with aclosing(rpc.sessions()) as sessions:
                session = await anext(sessions)
            nacos.connections[0].drop()
            await session.wait_closed()
            await nacos.connected(2)
            with pytest.raises(UnavailableError, match=r"^ConfigQueryRequest was not sent: .* conn-1 ") as raised:
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE, session=session)

    # The server did nothing, which the exception says by its type.
    assert type(raised.value) is UnavailableError
    assert "ConfigQueryRequest" not in nacos.received_types()


@pytest.mark.parametrize("cut", ["dropped", "unregistered"])
async def test_a_request_on_a_session_that_fails_raises_unavailable_without_a_retry(nacos: FakeNacos, cut: str) -> None:
    async def fail(request: ConfigQueryRequest, headers: Mapping[str, str]) -> Response:
        if cut == "unregistered":
            return ErrorResponse(result_code=500, error_code=301)
        nacos.connections[0].drop()
        await anyio.sleep_forever()
        raise AssertionError

    nacos.handle(ConfigQueryRequest, fail)

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc, aclosing(rpc.sessions()) as sessions:
            session = await anext(sessions)
            # An unpinned request would be retried until its timeout and then report it.
            with pytest.raises(UnavailableError, match=r"^ConfigQueryRequest (?!got no answer)") as raised:
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE, session=session)
            await session.wait_closed()
            await nacos.connected(2)

    # A server that no longer knows the connection did nothing; one whose connection dropped may have.
    assert type(raised.value) is (UnavailableError if cut == "unregistered" else UnansweredError)
    assert nacos.received_types().count("ConfigQueryRequest") == 1


_BUSY = ConfigQueryResponse(result_code=500, error_code=400, message="requested file is being modified")


async def test_a_busy_server_is_asked_again_on_the_same_connection_beyond_the_retries_of_failures(
    nacos: FakeNacos,
) -> None:
    nacos.handle(ConfigQueryRequest, _Script(*[_BUSY] * 6))

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            response = await rpc.request(ConfigQueryRequest(), resource=_RESOURCE)

    queries = [item.connection_id for item in nacos.received if isinstance(item.message, ConfigQueryRequest)]
    assert response == ConfigQueryResponse(content="x")
    assert queries == ["conn-1"] * 7


async def test_a_server_still_busy_at_the_timeout_raises_unavailable_as_itself(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, lambda request, headers: _BUSY)
    # The pause after the busy answer outlasts the timeout, which therefore ends no attempt on its way.
    slow = Backoff(initial=60.0, maximum=60.0, jitter=0.0)

    with anyio.fail_after(5):
        async with _connect([nacos.address], backoff=slow) as rpc:
            with pytest.raises(
                UnavailableError, match=r"was not handled within 2\.0 s: .* is busy: .*modified"
            ) as raised:
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE)

    # The server did nothing, which the exception says by its type.
    assert type(raised.value) is UnavailableError
    assert nacos.received_types().count("ConfigQueryRequest") == 1


async def test_a_request_on_a_session_that_the_server_answers_busy_raises_unavailable_without_a_retry(
    nacos: FakeNacos,
) -> None:
    nacos.handle(ConfigQueryRequest, _Script(_BUSY))

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc, aclosing(rpc.sessions()) as sessions:
            session = await anext(sessions)
            with pytest.raises(UnavailableError, match="being modified") as raised:
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE, session=session)
            # A busy server knows the session, which stays.
            response = await rpc.request(ConfigQueryRequest(), resource=_RESOURCE, session=session)

    queries = [item.connection_id for item in nacos.received if isinstance(item.message, ConfigQueryRequest)]
    assert type(raised.value) is UnavailableError
    assert (response, queries) == (ConfigQueryResponse(content="x"), ["conn-1", "conn-1"])


async def test_sessions_yields_the_current_session_then_each_new_one(nacos: FakeNacos) -> None:
    seen: list[str] = []

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc, aclosing(rpc.sessions()) as sessions:
            async for session in sessions:
                seen.append(session.id)
                if len(seen) == 2:
                    break
                (await nacos.connected(len(seen))).drop()

    assert seen == ["conn-1", "conn-2"]


async def test_sessions_end_when_the_transport_closes(nacos: FakeNacos) -> None:
    seen: list[Session] = []

    async def follow(rpc: Rpc) -> None:
        seen.extend([session async for session in rpc.sessions()])

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group, _connect([nacos.address]) as rpc:
            task_group.start_soon(follow, rpc)
            await wait_all_tasks_blocked()

    assert [session.id for session in seen] == ["conn-1"]


async def test_abilities_wait_for_a_session_instead_of_answering_empty(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            async with aclosing(rpc.sessions()) as sessions:
                first = await anext(sessions)
            nacos.refuse = True
            nacos.connections[0].drop()
            await first.wait_closed()
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(_accept_after_refusing, nacos)
                abilities = await rpc.abilities()

    assert dict(abilities) == nacos.abilities
    assert len(nacos.connections) == 2


async def _accept_after_refusing(*servers: FakeNacos) -> None:
    """Let `servers` accept connections once each has refused a server check after the first one it took."""
    for server in servers:
        await server.requested(ServerCheckRequest, 2)
    for server in servers:
        server.refuse = False


def _broken(request: Request[Any], headers: Mapping[str, str]) -> Response:
    raise LookupError("the handler failed")


@pytest.mark.parametrize(
    "answer",
    [lambda request, headers: HealthCheckResponse(result_code=500, error_code=500), _broken],
    ids=["failure", "no-answer"],
)
async def test_a_failed_health_check_makes_the_client_reconnect(nacos: FakeNacos, answer: Any) -> None:
    nacos.handle(HealthCheckRequest, answer)

    with anyio.fail_after(5):
        async with _connect([nacos.address], keepalive=0.05):
            await nacos.connected(2)
        await nacos.connections[0].closed.wait()


async def test_a_handshake_longer_than_keepalive_is_health_checked_without_reconnecting() -> None:
    # A server that does not negotiate abilities makes the setup wait longer than this keepalive.
    async with FakeNacos(negotiation=False) as nacos:
        with anyio.fail_after(5):
            async with _connect([nacos.address], keepalive=0.05):
                await nacos.requested(HealthCheckRequest, 2)

        assert nacos.received_types().count("ServerCheckRequest") == 1


async def test_a_request_that_fails_on_every_attempt_raises_unavailable_with_the_last_failure(
    nacos: FakeNacos,
) -> None:
    nacos.handle(ConfigQueryRequest, _broken)

    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            with pytest.raises(UnavailableError, match=r"ConfigQueryRequest got no answer within 2\.0 s: .*UNKNOWN"):
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE)

    assert nacos.received_types().count("ConfigQueryRequest") == 4


async def test_a_connect_reset_to_an_unknown_server_reconnects_to_a_listed_one(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _connect([nacos.address]):
            response = await (await nacos.connected()).push(ConnectResetRequest(server_ip="10.9.9.9", server_port="1"))
            await nacos.connected(2)

    assert response == ConnectResetResponse(request_id="push-1")


async def test_connect_reset_moves_the_client_to_the_named_server() -> None:
    async with FakeNacos() as first, FakeNacos() as second:
        with anyio.fail_after(5):
            async with _connect([first.address, second.address]):
                old, new = (first, second) if first.connections else (second, first)
                response = await old.connections[0].push(new.reset_to())
                await new.connected()

        assert response == ConnectResetResponse(request_id="push-1")
        with anyio.fail_after(5):
            await old.connections[0].closed.wait()


async def test_a_server_leaving_the_list_makes_the_client_switch() -> None:
    async with FakeNacos() as first, FakeNacos() as second:
        servers: Latest[Sequence[Address]] = Latest([first.address])
        with anyio.fail_after(5):
            async with _connect(servers):
                servers.publish([second.address])
                await second.connected()
                await first.connections[0].closed.wait()


class _Servers(Latest[Sequence[Address]]):
    """A server list that tells when the client found it empty."""

    def __init__(self, value: Sequence[Address]) -> None:
        super().__init__(value)
        self.found_empty = anyio.Event()

    @property
    def value(self) -> Sequence[Address]:
        value = super().value
        if not value:
            self.found_empty.set()
        return value


async def test_an_empty_server_list_waits_for_servers_instead_of_failing(nacos: FakeNacos) -> None:
    servers = _Servers([nacos.address])

    with anyio.fail_after(5):
        async with _connect(servers) as rpc:
            servers.publish([])
            await servers.found_empty.wait()
            servers.publish([nacos.address])
            await nacos.connected(2)
            response = await rpc.request(HealthCheckRequest(), resource=_RESOURCE)

    assert response == HealthCheckResponse()


async def test_the_client_keeps_trying_the_servers_until_one_answers_and_warns_once_per_server(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="asyncnacos.utils.failure")
    async with FakeNacos() as first, FakeNacos() as second:
        first.refuse = second.refuse = True
        with anyio.fail_after(5):
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(_accept_after_refusing, first, second)
                async with _connect([first.address, second.address]) as rpc:
                    response = await rpc.request(HealthCheckRequest(), resource=_RESOURCE)

        connections = (len(first.connections), len(second.connections))
    reports = [record.levelno for record in caplog.records if record.name == "asyncnacos.utils.failure"]

    assert response == HealthCheckResponse()
    assert sorted(connections) == [0, 1]
    # Each server failed at least twice, but only its first failure warns, and the connection ends the outage.
    assert (reports.count(logging.WARNING), reports.count(logging.INFO), reports[-1]) == (2, 1, logging.INFO)
    assert reports.count(logging.DEBUG) >= 2


async def test_client_detection_is_answered_by_the_transport_and_other_pushes_by_the_handler(
    nacos: FakeNacos,
) -> None:
    pushed: list[Request[Any]] = []

    async def handle(request: Request[Any]) -> Response | None:
        pushed.append(request)
        return ConfigChangeNotifyResponse()

    with anyio.fail_after(5):
        async with _connect([nacos.address], handle=handle):
            connection = await nacos.connected()
            detection = await connection.push(ClientDetectionRequest())
            notify = await connection.push(ConfigChangeNotifyRequest(data_id="d"))

    assert (detection, notify) == (
        ClientDetectionResponse(request_id="push-1"),
        ConfigChangeNotifyResponse(request_id="push-2"),
    )
    assert pushed == [ConfigChangeNotifyRequest(request_id="push-2", data_id="d")]


async def test_request_without_a_connection_raises_unavailable(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            async with aclosing(rpc.sessions()) as sessions:
                session = await anext(sessions)
            nacos.refuse = True
            nacos.connections[0].drop()
            # Sent before the client sees the drop, the request would go out on the closing connection, its outcome
            # unknown; this test is about a client that knows it has no connection.
            await session.wait_closed()
            with pytest.raises(UnavailableError, match=r"HealthCheckRequest was not handled within 0\.3 s") as raised:
                await rpc.request(HealthCheckRequest(), resource=_RESOURCE, timeout=0.3)

    assert type(raised.value) is UnavailableError


async def test_entering_fails_when_no_server_answers_and_leaves_no_task() -> None:
    with anyio.fail_after(5), pytest.raises(UnavailableError, match=r"No config server was ready within 0\.3 s"):
        async with _connect([_unused_address()], timeout=0.3):
            raise AssertionError

    assert library_tasks() == []


async def test_leaving_normally_answers_a_pending_push_and_closes_every_task(nacos: FakeNacos) -> None:
    handling = anyio.Event()
    answers: list[Response] = []

    async def answer_slowly(request: Request[Any]) -> Response | None:
        handling.set()
        await anyio.sleep(0.1)
        return ConfigChangeNotifyResponse()

    async def push() -> None:
        answers.append(await server_side.push(ConfigChangeNotifyRequest()))

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group, _connect([nacos.address], handle=answer_slowly):
            server_side = await nacos.connected()
            task_group.start_soon(push)
            await handling.wait()
        await server_side.closed.wait()

    assert answers == [ConfigChangeNotifyResponse(request_id="push-1")]
    assert library_tasks() == []


async def test_cancelling_releases_at_once_without_answering_a_pending_push(
    nacos: FakeNacos, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A wait for the answer would outlast the time limit below, however slow the machine.
    monkeypatch.setattr(connection_module, "_CLOSE_TIMEOUT", 60.0)
    handling = anyio.Event()

    async def hang(request: Request[Any]) -> Response | None:
        handling.set()
        await anyio.sleep_forever()

    with anyio.fail_after(5):
        with anyio.CancelScope() as scope:
            async with _connect([nacos.address], handle=hang):
                server_side = await nacos.connected()
                await server_side.send(ConfigChangeNotifyRequest(request_id="push-1"))
                await handling.wait()
                scope.cancel()
        await server_side.closed.wait()

    assert "ConfigChangeNotifyResponse" not in nacos.received_types()
    assert library_tasks() == []


async def test_a_request_the_server_does_not_answer_in_time_raises_unavailable_naming_the_server(
    nacos: FakeNacos,
) -> None:
    async def hang(request: ConfigQueryRequest, headers: Mapping[str, str]) -> Response:
        await anyio.sleep_forever()
        raise AssertionError

    nacos.handle(ConfigQueryRequest, hang)
    with anyio.fail_after(5):
        async with _connect([nacos.address]) as rpc:
            with pytest.raises(
                UnavailableError, match=rf"ConfigQueryRequest got no answer within 0\.3 s: .*{nacos.address}"
            ):
                await rpc.request(ConfigQueryRequest(), resource=_RESOURCE, timeout=0.3)
            response = await rpc.request(HealthCheckRequest(), resource=_RESOURCE)

    assert response == HealthCheckResponse()


async def test_a_connection_the_server_drops_right_after_the_handshake_counts_as_a_failure(nacos: FakeNacos) -> None:
    delay = 0.2

    with anyio.fail_after(5):
        async with connect_grpc(
            module="config",
            servers=Latest([nacos.address]),
            handle=unanswered,
            backoff=Backoff(initial=delay, maximum=delay, jitter=0),
            port_offset=PORT_OFFSET,
        ):
            first = await nacos.connected()
            dropped = anyio.current_time()
            first.drop()
            await nacos.connected(2)
            gap = anyio.current_time() - dropped

    assert gap >= delay


async def test_the_client_reconnects_at_once_when_a_connection_that_lasted_is_lost(
    nacos: FakeNacos, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Every connection counts as one that lasted, as when a server restarts.
    monkeypatch.setattr(client_module, "_STABLE", 0.0)

    with anyio.fail_after(5):
        async with _connect([nacos.address], backoff=Backoff(initial=60, maximum=60)):
            (await nacos.connected()).drop()
            await nacos.connected(2)


async def test_a_connection_in_use_is_not_health_checked(nacos: FakeNacos) -> None:
    nacos.handle(ConfigQueryRequest, _Script())
    keepalive = 0.5

    with anyio.fail_after(5):
        async with _connect([nacos.address], keepalive=keepalive) as rpc:
            end = anyio.current_time() + 2 * keepalive
            while anyio.current_time() < end:
                await rpc.request(ConfigQueryRequest(data_id="d"), resource=_RESOURCE)

    assert "HealthCheckRequest" not in nacos.received_types()


async def test_passing_health_checks_keep_the_connection(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _connect([nacos.address], keepalive=0.05):
            await nacos.requested(HealthCheckRequest, 2)

    assert len(nacos.connections) == 1


async def test_a_request_that_waits_for_a_connection_when_the_transport_closes_raises_unavailable(
    nacos: FakeNacos,
) -> None:
    failures: list[NacosError] = []

    async def request(rpc: Rpc) -> None:
        try:
            await rpc.request(HealthCheckRequest(), resource=_RESOURCE, timeout=60.0)
        except NacosError as exc:
            failures.append(exc)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group, _connect([nacos.address]) as rpc:
            async with aclosing(rpc.sessions()) as sessions:
                session = await anext(sessions)
            nacos.refuse = True
            (await nacos.connected()).drop()
            await session.wait_closed()
            task_group.start_soon(request, rpc)
            await anyio.sleep(0.05)

    # Nothing was sent, which the exception says by its type.
    assert [(type(failure), failure.message) for failure in failures] == [
        (UnavailableError, "HealthCheckRequest was not handled within 60.0 s: The connection is closed")
    ]


async def test_abilities_raise_unavailable_when_no_session_comes_within_the_timeout(nacos: FakeNacos) -> None:
    with anyio.fail_after(5):
        async with _connect([nacos.address], timeout=1.0) as rpc:
            async with aclosing(rpc.sessions()) as sessions:
                session = await anext(sessions)
            nacos.refuse = True
            (await nacos.connected()).drop()
            await session.wait_closed()
            with pytest.raises(UnavailableError, match="No server was ready within"):
                await rpc.abilities()
