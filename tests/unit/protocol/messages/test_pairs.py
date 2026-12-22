import pytest

from asyncnacos.protocol.messages import config, connection, lock, mcp, naming
from asyncnacos.protocol.messages.base import Request

# The response each request expects, as the Java server answers a request and the Java client answers a push.
_RESPONSES = {
    "ServerCheckRequest": "ServerCheckResponse",
    "ConnectionSetupRequest": "Response",
    "SetupAckRequest": "SetupAckResponse",
    "HealthCheckRequest": "HealthCheckResponse",
    "ConnectResetRequest": "ConnectResetResponse",
    "ClientDetectionRequest": "ClientDetectionResponse",
    "ConfigQueryRequest": "ConfigQueryResponse",
    "ConfigPublishRequest": "ConfigPublishResponse",
    "ConfigRemoveRequest": "ConfigRemoveResponse",
    "ConfigBatchListenRequest": "ConfigChangeBatchListenResponse",
    "ConfigChangeNotifyRequest": "ConfigChangeNotifyResponse",
    "ConfigFuzzyWatchRequest": "ConfigFuzzyWatchResponse",
    "ConfigFuzzyWatchSyncRequest": "ConfigFuzzyWatchSyncResponse",
    "ConfigFuzzyWatchChangeNotifyRequest": "ConfigFuzzyWatchChangeNotifyResponse",
    "InstanceRequest": "InstanceResponse",
    "BatchInstanceRequest": "BatchInstanceResponse",
    "PersistentInstanceRequest": "InstanceResponse",
    "ServiceQueryRequest": "QueryServiceResponse",
    "SubscribeServiceRequest": "SubscribeServiceResponse",
    "NotifySubscriberRequest": "NotifySubscriberResponse",
    "ServiceListRequest": "ServiceListResponse",
    "NamingFuzzyWatchRequest": "NamingFuzzyWatchResponse",
    "NamingFuzzyWatchSyncRequest": "NamingFuzzyWatchChangeNotifyResponse",
    "NamingFuzzyWatchChangeNotifyRequest": "NamingFuzzyWatchChangeNotifyResponse",
    "LockOperationRequest": "LockOperationResponse",
    "LockNotificationRequest": "LockNotificationResponse",
    "QueryMcpServerRequest": "QueryMcpServerResponse",
    "ReleaseMcpServerRequest": "ReleaseMcpServerResponse",
    "McpServerEndpointRequest": "McpServerEndpointResponse",
}

_REQUESTS = sorted(
    (
        item
        for module in (config, connection, lock, mcp, naming)
        for item in map(vars(module).get, module.__all__)
        if isinstance(item, type) and issubclass(item, Request)
    ),
    key=lambda item: item.__name__,
)


def test_every_request_is_listed():
    assert sorted(request.__name__ for request in _REQUESTS) == sorted(_RESPONSES)


@pytest.mark.parametrize("request_type", _REQUESTS, ids=lambda item: item.__name__)
def test_a_request_names_the_response_that_answers_it(request_type: type[Request]):
    assert request_type().response_type.__name__ == _RESPONSES[request_type.__name__]
