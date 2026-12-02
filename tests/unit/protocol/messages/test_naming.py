import json

import msgspec
import pytest

from asyncnacos.protocol.codec import decode
from asyncnacos.protocol.messages.base import Message, message_type
from asyncnacos.protocol.messages.naming import (
    BatchInstanceRequest,
    BatchInstanceResponse,
    Instance,
    InstanceRequest,
    InstanceResponse,
    NamingFuzzyWatchChangeNotifyRequest,
    NamingFuzzyWatchChangeNotifyResponse,
    NamingFuzzyWatchContext,
    NamingFuzzyWatchRequest,
    NamingFuzzyWatchResponse,
    NamingFuzzyWatchSyncRequest,
    NamingFuzzyWatchSyncResponse,
    NotifySubscriberRequest,
    NotifySubscriberResponse,
    PersistentInstanceRequest,
    QueryServiceResponse,
    ServiceInfo,
    ServiceListRequest,
    ServiceListResponse,
    ServiceQueryRequest,
    SubscribeServiceRequest,
    SubscribeServiceResponse,
)
from asyncnacos.protocol.payload import encode_payload

_ENVELOPE = {"resultCode": 200, "errorCode": 0, "message": None, "requestId": ""}
_INSTANCE = Instance(ip="10.0.0.1", port=8080, cluster_name="DEFAULT", metadata={"zone": "a"})
_INSTANCE_JSON = {"ip": "10.0.0.1", "port": 8080, "clusterName": "DEFAULT", "metadata": {"zone": "a"}}
_SERVICE = {"namespace": "ns", "serviceName": "orders", "groupName": "DEFAULT_GROUP"}

# What the Java server sends for a ServiceInfo, including the properties that have no setter.
_SERVICE_INFO_JAVA = {
    "name": "orders",
    "groupName": "DEFAULT_GROUP",
    "clusters": "DEFAULT",
    "cacheMillis": 10000,
    "hosts": [
        {
            "instanceId": "10.0.0.1#8080#DEFAULT#DEFAULT_GROUP@@orders",
            "ip": "10.0.0.1",
            "port": 8080,
            "weight": 2.0,
            "healthy": False,
            "enabled": True,
            "ephemeral": False,
            "clusterName": "DEFAULT",
            "serviceName": "DEFAULT_GROUP@@orders",
            "metadata": {"zone": "a"},
            "instanceHeartBeatInterval": 5000,
            "ipDeleteTimeout": 30000,
        }
    ],
    "lastRefTime": 1700000000000,
    "checksum": "abc",
    "allIps": False,
    "reachProtectionThreshold": True,
    "valid": True,
}
_SERVICE_INFO = ServiceInfo(
    name="orders",
    group_name="DEFAULT_GROUP",
    clusters="DEFAULT",
    cache_millis=10000,
    hosts=[
        Instance(
            instance_id="10.0.0.1#8080#DEFAULT#DEFAULT_GROUP@@orders",
            ip="10.0.0.1",
            port=8080,
            weight=2.0,
            healthy=False,
            ephemeral=False,
            cluster_name="DEFAULT",
            service_name="DEFAULT_GROUP@@orders",
            metadata={"zone": "a"},
        )
    ],
    last_ref_time=1700000000000,
    checksum="abc",
    reach_protection_threshold=True,
)

_ENCODED = [
    pytest.param(
        InstanceRequest(
            request_id="1",
            namespace="ns",
            service_name="orders",
            group_name="DEFAULT_GROUP",
            type="registerInstance",
            instance=_INSTANCE,
        ),
        {"requestId": "1", **_SERVICE, "type": "registerInstance", "instance": _INSTANCE_JSON},
        id="InstanceRequest",
    ),
    pytest.param(
        InstanceRequest(
            namespace="ns",
            service_name="orders",
            group_name="DEFAULT_GROUP",
            type="deregisterInstance",
            instance=Instance(ip="10.0.0.1", port=8080, weight=0.5, healthy=False, enabled=False, ephemeral=False),
        ),
        {
            **_SERVICE,
            "type": "deregisterInstance",
            "instance": {
                "ip": "10.0.0.1",
                "port": 8080,
                "weight": 0.5,
                "healthy": False,
                "enabled": False,
                "ephemeral": False,
            },
        },
        id="InstanceRequest-flags",
    ),
    pytest.param(
        BatchInstanceRequest(
            namespace="ns",
            service_name="orders",
            group_name="DEFAULT_GROUP",
            type="batchRegisterInstance",
            instances=[_INSTANCE],
        ),
        {**_SERVICE, "type": "batchRegisterInstance", "instances": [_INSTANCE_JSON]},
        id="BatchInstanceRequest",
    ),
    pytest.param(
        PersistentInstanceRequest(
            namespace="ns",
            service_name="orders",
            group_name="DEFAULT_GROUP",
            type="registerInstance",
            instance=Instance(ip="10.0.0.1", port=8080, ephemeral=False),
        ),
        {**_SERVICE, "type": "registerInstance", "instance": {"ip": "10.0.0.1", "port": 8080, "ephemeral": False}},
        id="PersistentInstanceRequest",
    ),
    pytest.param(
        InstanceResponse(type="registerInstance"),
        {**_ENVELOPE, "type": "registerInstance"},
        id="InstanceResponse",
    ),
    pytest.param(
        BatchInstanceResponse(type="batchRegisterInstance"),
        {**_ENVELOPE, "type": "batchRegisterInstance"},
        id="BatchInstanceResponse",
    ),
    pytest.param(
        ServiceQueryRequest(
            namespace="ns", service_name="orders", group_name="DEFAULT_GROUP", cluster="a,b", healthy_only=True
        ),
        {**_SERVICE, "cluster": "a,b", "healthyOnly": True},
        id="ServiceQueryRequest",
    ),
    pytest.param(
        QueryServiceResponse(service_info=ServiceInfo(name="orders", group_name="DEFAULT_GROUP")),
        {
            **_ENVELOPE,
            "serviceInfo": {
                "name": "orders",
                "groupName": "DEFAULT_GROUP",
                "clusters": None,
                "cacheMillis": 1000,
                "hosts": [],
                "lastRefTime": 0,
                "checksum": "",
                "allIps": False,
                "reachProtectionThreshold": False,
            },
        },
        id="QueryServiceResponse",
    ),
    pytest.param(
        SubscribeServiceRequest(
            namespace="ns", service_name="orders", group_name="DEFAULT_GROUP", subscribe=True, clusters="a"
        ),
        {**_SERVICE, "subscribe": True, "clusters": "a"},
        id="SubscribeServiceRequest",
    ),
    pytest.param(
        ServiceListRequest(namespace="ns", service_name="", group_name="DEFAULT_GROUP", page_no=1, page_size=50),
        {"namespace": "ns", "serviceName": "", "groupName": "DEFAULT_GROUP", "pageNo": 1, "pageSize": 50},
        id="ServiceListRequest",
    ),
    pytest.param(
        ServiceListResponse(count=2, service_names=["a", "b"]),
        {**_ENVELOPE, "count": 2, "serviceNames": ["a", "b"]},
        id="ServiceListResponse",
    ),
    pytest.param(
        NamingFuzzyWatchRequest(
            initializing=True,
            namespace="ns",
            group_key_pattern="*>>*",
            received_group_keys=["g@@s"],
            watch_type="CANCEL_WATCH",
        ),
        {
            "initializing": True,
            "namespace": "ns",
            "groupKeyPattern": "*>>*",
            "receivedGroupKeys": ["g@@s"],
            "watchType": "CANCEL_WATCH",
        },
        id="NamingFuzzyWatchRequest",
    ),
    pytest.param(
        NotifySubscriberResponse(),
        _ENVELOPE,
        id="NotifySubscriberResponse",
    ),
]


@pytest.mark.parametrize(("message", "expected"), _ENCODED)
def test_message_encodes_to_the_json_the_server_reads(message: Message, expected):
    assert json.loads(msgspec.json.encode(message)) == expected
    assert message_type(type(message).__name__) is type(message)


@pytest.mark.parametrize(
    "response",
    [NamingFuzzyWatchResponse, NamingFuzzyWatchSyncResponse, NamingFuzzyWatchChangeNotifyResponse],
)
def test_empty_response_encodes_the_success_envelope(response):
    assert json.loads(msgspec.json.encode(response())) == _ENVELOPE
    assert message_type(response.__name__) is response


@pytest.mark.parametrize(
    ("type_name", "body", "expected"),
    [
        pytest.param(
            "QueryServiceResponse",
            {"resultCode": 200, "errorCode": 0, "success": True, "requestId": "1", "serviceInfo": _SERVICE_INFO_JAVA},
            QueryServiceResponse(request_id="1", service_info=_SERVICE_INFO),
            id="QueryServiceResponse",
        ),
        pytest.param(
            "SubscribeServiceResponse",
            {"resultCode": 200, "success": True, "message": "success", "serviceInfo": _SERVICE_INFO_JAVA},
            SubscribeServiceResponse(message="success", service_info=_SERVICE_INFO),
            id="SubscribeServiceResponse",
        ),
        pytest.param(
            "NotifySubscriberRequest",
            {"headers": {}, "requestId": "2", "module": "naming", "serviceInfo": _SERVICE_INFO_JAVA},
            NotifySubscriberRequest(request_id="2", service_info=_SERVICE_INFO),
            id="NotifySubscriberRequest",
        ),
        pytest.param(
            "NotifySubscriberRequest",
            {"headers": {}, "module": "naming", "serviceInfo": {"name": "orders", "hosts": [], "valid": True}},
            NotifySubscriberRequest(service_info=ServiceInfo(name="orders")),
            id="NotifySubscriberRequest-empty-service",
        ),
        pytest.param(
            "InstanceResponse",
            {"resultCode": 200, "success": True, "type": "deregisterInstance"},
            InstanceResponse(type="deregisterInstance"),
            id="InstanceResponse",
        ),
        pytest.param(
            "ServiceListResponse",
            {"resultCode": 200, "success": True, "message": "success", "count": 3, "serviceNames": ["a", "b"]},
            ServiceListResponse(message="success", count=3, service_names=["a", "b"]),
            id="ServiceListResponse",
        ),
        pytest.param(
            "NamingFuzzyWatchSyncRequest",
            {
                "headers": {},
                "module": "naming",
                "syncType": "FUZZY_WATCH_INIT_NOTIFY",
                "groupKeyPattern": "*>>*",
                "contexts": [{"serviceKey": "ns@@g@@s", "changedType": "ADD_SERVICE"}],
                "totalBatch": 2,
                "currentBatch": 1,
            },
            NamingFuzzyWatchSyncRequest(
                sync_type="FUZZY_WATCH_INIT_NOTIFY",
                group_key_pattern="*>>*",
                contexts=[NamingFuzzyWatchContext(service_key="ns@@g@@s", changed_type="ADD_SERVICE")],
                total_batch=2,
                current_batch=1,
            ),
            id="NamingFuzzyWatchSyncRequest",
        ),
        pytest.param(
            "NamingFuzzyWatchChangeNotifyRequest",
            {
                "headers": {},
                "module": "naming",
                "syncType": "FUZZY_WATCH_RESOURCE_CHANGED",
                "serviceKey": "ns@@g@@s",
                "changedType": "INSTANCE_CHANGED",
            },
            NamingFuzzyWatchChangeNotifyRequest(
                sync_type="FUZZY_WATCH_RESOURCE_CHANGED", service_key="ns@@g@@s", changed_type="INSTANCE_CHANGED"
            ),
            id="NamingFuzzyWatchChangeNotifyRequest",
        ),
    ],
)
def test_message_decodes_the_json_the_java_server_writes(type_name, body, expected):
    data = encode_payload(type_name, json.dumps(body).encode())

    assert decode(data) == (expected, {})
