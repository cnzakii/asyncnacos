import json

import msgspec
import pytest

from asyncnacos.protocol.codec import decode
from asyncnacos.protocol.messages.base import Message, message_type
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockNotificationRequest,
    LockNotificationResponse,
    LockNotificationType,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
    LockResult,
)
from asyncnacos.protocol.payload import encode_payload

_ENVELOPE = {"resultCode": 200, "errorCode": 0, "message": None, "requestId": ""}

_ENCODED = [
    pytest.param(
        LockOperationRequest(
            request_id="1",
            lock_instance=LockInstance(
                key="orders",
                expired_time=30000,
                lock_type="NACOS_LOCK",
                owner="client-1",
                wait_time=5000,
                waiter_retry=True,
            ),
            lock_operation_enum=LockOperation.ACQUIRE,
        ),
        {
            "requestId": "1",
            "lockInstance": {
                "key": "orders",
                "expiredTime": 30000,
                "lockType": "NACOS_LOCK",
                "owner": "client-1",
                "waitTime": 5000,
                "waiterRetry": True,
            },
            "lockOperationEnum": "ACQUIRE",
        },
        id="LockOperationRequest",
    ),
    pytest.param(
        LockOperationRequest(
            lock_instance=LockInstance(key="orders", expired_time=30000, lock_type="NACOS_LOCK"),
            lock_operation_enum=LockOperation.RELEASE,
        ),
        {
            "lockInstance": {"key": "orders", "expiredTime": 30000, "lockType": "NACOS_LOCK"},
            "lockOperationEnum": "RELEASE",
        },
        id="LockOperationRequest-defaults",
    ),
    pytest.param(
        LockOperationResponse(result=True, lock_result=LockResult(success=True, reentrant_count=1)),
        {
            **_ENVELOPE,
            "result": True,
            "lockResult": {"success": True, "reentrantCount": 1, "waitPosition": -1, "errorMessage": None},
        },
        id="LockOperationResponse",
    ),
]


@pytest.mark.parametrize(("message", "expected"), _ENCODED)
def test_message_encodes_to_the_json_the_server_reads(message: Message, expected):
    assert json.loads(msgspec.json.encode(message)) == expected
    assert message_type(type(message).__name__) is type(message)


def test_lock_notification_response_encodes_the_success_envelope():
    assert json.loads(msgspec.json.encode(LockNotificationResponse())) == _ENVELOPE
    assert message_type("LockNotificationResponse") is LockNotificationResponse


@pytest.mark.parametrize(
    ("type_name", "body", "expected"),
    [
        pytest.param(
            "LockOperationResponse",
            {"resultCode": 200, "success": True, "result": True},
            LockOperationResponse(result=True),
            id="LockOperationResponse-result-only",
        ),
        pytest.param(
            "LockOperationResponse",
            {
                "resultCode": 200,
                "success": True,
                "result": False,
                "lockResult": {"success": False, "reentrantCount": 0, "waitPosition": 2, "waiting": True},
            },
            LockOperationResponse(result=False, lock_result=LockResult(wait_position=2)),
            id="LockOperationResponse-waiting",
        ),
        pytest.param(
            "LockOperationResponse",
            {"resultCode": 500, "success": False, "message": "no lock", "result": False},
            LockOperationResponse(result_code=500, message="no lock", result=False),
            id="LockOperationResponse-failure",
        ),
        pytest.param(
            "LockNotificationRequest",
            {
                "headers": {},
                "requestId": "3",
                "module": "lock",
                "lockKey": "orders",
                "lockType": "NACOS_LOCK",
                "owner": "client-1",
                "notificationType": "AVAILABLE",
            },
            LockNotificationRequest(
                request_id="3",
                lock_key="orders",
                lock_type="NACOS_LOCK",
                owner="client-1",
                notification_type=LockNotificationType.AVAILABLE,
            ),
            id="LockNotificationRequest",
        ),
    ],
)
def test_message_decodes_the_json_the_java_server_writes(type_name, body, expected):
    data = encode_payload(type_name, json.dumps(body).encode())

    assert decode(data) == (expected, {})
