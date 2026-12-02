import json

import msgspec
import pytest

from asyncnacos.protocol.codec import decode
from asyncnacos.protocol.messages.base import Message, message_type
from asyncnacos.protocol.messages.config import (
    ConfigBatchListenRequest,
    ConfigChangeBatchListenResponse,
    ConfigChangeNotifyRequest,
    ConfigChangeNotifyResponse,
    ConfigContext,
    ConfigFuzzyWatchChangeNotifyRequest,
    ConfigFuzzyWatchChangeNotifyResponse,
    ConfigFuzzyWatchContext,
    ConfigFuzzyWatchRequest,
    ConfigFuzzyWatchResponse,
    ConfigFuzzyWatchSyncRequest,
    ConfigFuzzyWatchSyncResponse,
    ConfigListenContext,
    ConfigPublishRequest,
    ConfigPublishResponse,
    ConfigQueryRequest,
    ConfigQueryResponse,
    ConfigRemoveRequest,
    ConfigRemoveResponse,
)
from asyncnacos.protocol.payload import encode_payload

_ENVELOPE = {"resultCode": 200, "errorCode": 0, "message": None, "requestId": ""}

_ENCODED = [
    pytest.param(
        ConfigQueryRequest(request_id="1", data_id="app.yaml", group="DEFAULT_GROUP", tenant=""),
        {"requestId": "1", "dataId": "app.yaml", "group": "DEFAULT_GROUP", "tenant": ""},
        id="ConfigQueryRequest",
    ),
    pytest.param(
        ConfigQueryResponse(
            content="a: 1",
            encrypted_data_key="k",
            content_type="yaml",
            md5="m",
            last_modified=1700000000000,
            beta=True,
            tag="t",
        ),
        {
            **_ENVELOPE,
            "content": "a: 1",
            "encryptedDataKey": "k",
            "contentType": "yaml",
            "md5": "m",
            "lastModified": 1700000000000,
            "beta": True,
            "tag": "t",
        },
        id="ConfigQueryResponse",
    ),
    pytest.param(
        ConfigPublishRequest(
            data_id="d",
            group="g",
            tenant="ns",
            content="c",
            cas_md5="m",
            addition_map={"type": "yaml", "appName": "orders"},
        ),
        {
            "dataId": "d",
            "group": "g",
            "tenant": "ns",
            "content": "c",
            "casMd5": "m",
            "additionMap": {"type": "yaml", "appName": "orders"},
        },
        id="ConfigPublishRequest",
    ),
    pytest.param(
        ConfigRemoveRequest(data_id="d", group="g", tenant="", tag="t"),
        {"dataId": "d", "group": "g", "tenant": "", "tag": "t"},
        id="ConfigRemoveRequest",
    ),
    pytest.param(
        ConfigBatchListenRequest(
            listen=False,
            config_listen_contexts=[ConfigListenContext(group="g", md5="m", data_id="d", tenant="")],
        ),
        {
            "listen": False,
            "configListenContexts": [{"group": "g", "md5": "m", "dataId": "d", "tenant": ""}],
        },
        id="ConfigBatchListenRequest-unlisten",
    ),
    pytest.param(ConfigBatchListenRequest(), {}, id="ConfigBatchListenRequest-defaults"),
    pytest.param(
        ConfigChangeBatchListenResponse(changed_configs=[ConfigContext(group="g", data_id="d", tenant="")]),
        {**_ENVELOPE, "changedConfigs": [{"group": "g", "dataId": "d", "tenant": ""}]},
        id="ConfigChangeBatchListenResponse",
    ),
    pytest.param(
        ConfigChangeNotifyRequest(request_id="2", data_id="d", group="g", tenant=""),
        {"requestId": "2", "dataId": "d", "group": "g", "tenant": ""},
        id="ConfigChangeNotifyRequest",
    ),
    pytest.param(
        ConfigFuzzyWatchRequest(
            group_key_pattern="*>>*", received_group_keys=["d+g+ns"], watch_type="WATCH", initializing=True
        ),
        {
            "groupKeyPattern": "*>>*",
            "receivedGroupKeys": ["d+g+ns"],
            "watchType": "WATCH",
            "initializing": True,
        },
        id="ConfigFuzzyWatchRequest",
    ),
    pytest.param(
        ConfigFuzzyWatchSyncRequest(
            group_key_pattern="*>>*",
            contexts=[ConfigFuzzyWatchContext(group_key="d+g+ns", changed_type="ADD_CONFIG")],
            sync_type="FUZZY_WATCH_INIT_NOTIFY",
            total_batch=2,
            current_batch=1,
        ),
        {
            "groupKeyPattern": "*>>*",
            "contexts": [{"groupKey": "d+g+ns", "changedType": "ADD_CONFIG"}],
            "syncType": "FUZZY_WATCH_INIT_NOTIFY",
            "totalBatch": 2,
            "currentBatch": 1,
        },
        id="ConfigFuzzyWatchSyncRequest",
    ),
    pytest.param(
        ConfigFuzzyWatchChangeNotifyRequest(group_key="d+g+ns", change_type="CONFIG_CHANGED"),
        {"groupKey": "d+g+ns", "changeType": "CONFIG_CHANGED"},
        id="ConfigFuzzyWatchChangeNotifyRequest",
    ),
]


@pytest.mark.parametrize(("message", "expected"), _ENCODED)
def test_message_encodes_to_the_json_the_server_reads(message: Message, expected):
    assert json.loads(msgspec.json.encode(message)) == expected
    assert message_type(type(message).__name__) is type(message)


@pytest.mark.parametrize(
    "response",
    [
        ConfigPublishResponse,
        ConfigRemoveResponse,
        ConfigChangeNotifyResponse,
        ConfigFuzzyWatchResponse,
        ConfigFuzzyWatchSyncResponse,
        ConfigFuzzyWatchChangeNotifyResponse,
    ],
)
def test_empty_response_encodes_the_success_envelope(response):
    assert json.loads(msgspec.json.encode(response())) == _ENVELOPE
    assert message_type(response.__name__) is response


@pytest.mark.parametrize(
    ("type_name", "body", "expected"),
    [
        pytest.param(
            "ConfigQueryResponse",
            {
                "resultCode": 200,
                "errorCode": 0,
                "success": True,
                "requestId": "1",
                "content": "a: 1",
                "contentType": "yaml",
                "md5": "m",
                "lastModified": 1700000000000,
                "beta": False,
                "notify": False,
            },
            ConfigQueryResponse(
                request_id="1", content="a: 1", content_type="yaml", md5="m", last_modified=1700000000000
            ),
            id="ConfigQueryResponse",
        ),
        pytest.param(
            "ConfigQueryResponse",
            {"resultCode": 500, "errorCode": 300, "success": False, "message": "config data not exist"},
            ConfigQueryResponse(result_code=500, error_code=300, message="config data not exist"),
            id="ConfigQueryResponse-not-found",
        ),
        pytest.param(
            "ConfigChangeNotifyRequest",
            {"headers": {}, "requestId": "4", "module": "config", "dataId": "d", "group": "g", "tenant": "ns"},
            ConfigChangeNotifyRequest(request_id="4", data_id="d", group="g", tenant="ns"),
            id="ConfigChangeNotifyRequest",
        ),
        pytest.param(
            "ConfigChangeBatchListenResponse",
            {
                "resultCode": 200,
                "success": True,
                "changedConfigs": [{"group": "g", "dataId": "d", "tenant": "ns"}],
            },
            ConfigChangeBatchListenResponse(changed_configs=[ConfigContext(group="g", data_id="d", tenant="ns")]),
            id="ConfigChangeBatchListenResponse",
        ),
        pytest.param(
            "ConfigChangeBatchListenResponse",
            {"resultCode": 200, "success": True},
            ConfigChangeBatchListenResponse(),
            id="ConfigChangeBatchListenResponse-no-changes",
        ),
        pytest.param(
            "ConfigFuzzyWatchSyncRequest",
            {
                "headers": {},
                "requestId": "5",
                "module": "config",
                "groupKeyPattern": "*>>*",
                "contexts": [{"groupKey": "d+g+ns", "changedType": "ADD_CONFIG"}],
                "syncType": "FUZZY_WATCH_INIT_NOTIFY",
                "totalBatch": 1,
                "currentBatch": 1,
            },
            ConfigFuzzyWatchSyncRequest(
                request_id="5",
                group_key_pattern="*>>*",
                contexts=[ConfigFuzzyWatchContext(group_key="d+g+ns", changed_type="ADD_CONFIG")],
                sync_type="FUZZY_WATCH_INIT_NOTIFY",
                total_batch=1,
                current_batch=1,
            ),
            id="ConfigFuzzyWatchSyncRequest",
        ),
        pytest.param(
            "ConfigFuzzyWatchChangeNotifyRequest",
            {"headers": {}, "module": "config", "groupKey": "d+g+ns", "changeType": "DELETE_CONFIG"},
            ConfigFuzzyWatchChangeNotifyRequest(group_key="d+g+ns", change_type="DELETE_CONFIG"),
            id="ConfigFuzzyWatchChangeNotifyRequest",
        ),
    ],
)
def test_message_decodes_the_json_the_java_server_writes(type_name, body, expected):
    data = encode_payload(type_name, json.dumps(body).encode())

    assert decode(data) == (expected, {})
