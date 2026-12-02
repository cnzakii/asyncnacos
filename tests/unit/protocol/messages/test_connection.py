import json

import msgspec
import pytest

from asyncnacos.protocol.codec import decode
from asyncnacos.protocol.messages.base import Message, message_type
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
    ServerCheckResponse,
    SetupAckRequest,
    SetupAckResponse,
)
from asyncnacos.protocol.payload import encode_payload

_ENCODED = [
    pytest.param(ServerCheckRequest(), {}, id="ServerCheckRequest"),
    pytest.param(
        ServerCheckResponse(request_id="1", connection_id="c1", support_ability_negotiation=True),
        {
            "resultCode": 200,
            "errorCode": 0,
            "message": None,
            "requestId": "1",
            "connectionId": "c1",
            "supportAbilityNegotiation": True,
        },
        id="ServerCheckResponse",
    ),
    pytest.param(
        ConnectionSetupRequest(
            client_version="asyncnacos 1.0", tenant="ns", labels={"module": "config"}, ability_table={"lock": True}
        ),
        {
            "clientVersion": "asyncnacos 1.0",
            "tenant": "ns",
            "labels": {"module": "config"},
            "abilityTable": {"lock": True},
        },
        id="ConnectionSetupRequest",
    ),
    pytest.param(
        SetupAckRequest(ability_table={"lock": False}), {"abilityTable": {"lock": False}}, id="SetupAckRequest"
    ),
    pytest.param(
        ConnectResetRequest(request_id="2", server_ip="10.0.0.2", server_port="8848", connection_id="c1"),
        {"requestId": "2", "serverIp": "10.0.0.2", "serverPort": "8848", "connectionId": "c1"},
        id="ConnectResetRequest",
    ),
    pytest.param(HealthCheckRequest(), {}, id="HealthCheckRequest"),
    pytest.param(ClientDetectionRequest(), {}, id="ClientDetectionRequest"),
    pytest.param(
        ErrorResponse(result_code=500, error_code=301, message="unregistered", request_id="3"),
        {"resultCode": 500, "errorCode": 301, "message": "unregistered", "requestId": "3"},
        id="ErrorResponse",
    ),
]

_BARE_RESPONSE = {"resultCode": 200, "errorCode": 0, "message": None, "requestId": ""}


@pytest.mark.parametrize(("message", "expected"), _ENCODED)
def test_message_encodes_to_the_json_the_server_reads(message: Message, expected):
    assert json.loads(msgspec.json.encode(message)) == expected
    assert message_type(type(message).__name__) is type(message)


@pytest.mark.parametrize(
    "response", [SetupAckResponse, HealthCheckResponse, ConnectResetResponse, ClientDetectionResponse]
)
def test_empty_response_encodes_the_success_envelope(response):
    assert json.loads(msgspec.json.encode(response())) == _BARE_RESPONSE


@pytest.mark.parametrize(
    ("type_name", "body", "expected"),
    [
        pytest.param(
            "ServerCheckResponse",
            {
                "resultCode": 200,
                "errorCode": 0,
                "success": True,
                "connectionId": "c1",
                "supportAbilityNegotiation": True,
            },
            ServerCheckResponse(connection_id="c1", support_ability_negotiation=True),
            id="ServerCheckResponse",
        ),
        pytest.param(
            "ServerCheckResponse",
            {"resultCode": 200, "success": True, "connectionId": "c1"},
            ServerCheckResponse(connection_id="c1"),
            id="ServerCheckResponse-ability-omitted",
        ),
        pytest.param(
            "SetupAckRequest",
            {"headers": {}, "requestId": "5", "module": "internal", "abilityTable": {"lock": True}},
            SetupAckRequest(request_id="5", ability_table={"lock": True}),
            id="SetupAckRequest",
        ),
        pytest.param(
            "ConnectResetRequest",
            {"headers": {}, "requestId": "6", "module": "internal", "serverIp": "10.0.0.3", "serverPort": "8849"},
            ConnectResetRequest(request_id="6", server_ip="10.0.0.3", server_port="8849"),
            id="ConnectResetRequest",
        ),
        pytest.param(
            "ClientDetectionRequest",
            {"headers": {}, "requestId": "7", "module": "internal"},
            ClientDetectionRequest(request_id="7"),
            id="ClientDetectionRequest",
        ),
        pytest.param(
            "ErrorResponse",
            {"resultCode": 500, "errorCode": 500, "success": False, "message": "boom", "requestId": "8"},
            ErrorResponse(result_code=500, error_code=500, message="boom", request_id="8"),
            id="ErrorResponse",
        ),
    ],
)
def test_message_decodes_the_json_the_java_server_writes(type_name, body, expected):
    data = encode_payload(type_name, json.dumps(body).encode())

    assert decode(data) == (expected, {})
