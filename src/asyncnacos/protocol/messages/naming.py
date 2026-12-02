"""Messages of the naming service."""

from typing import TypeVar

import msgspec

from .base import Request, Response

__all__ = [
    "BatchInstanceRequest",
    "BatchInstanceResponse",
    "Instance",
    "InstanceRequest",
    "InstanceResponse",
    "NamingFuzzyWatchChangeNotifyRequest",
    "NamingFuzzyWatchChangeNotifyResponse",
    "NamingFuzzyWatchContext",
    "NamingFuzzyWatchRequest",
    "NamingFuzzyWatchResponse",
    "NamingFuzzyWatchSyncRequest",
    "NamingFuzzyWatchSyncResponse",
    "NotifySubscriberRequest",
    "NotifySubscriberResponse",
    "PersistentInstanceRequest",
    "QueryServiceResponse",
    "ServiceInfo",
    "ServiceListRequest",
    "ServiceListResponse",
    "ServiceQueryRequest",
    "SubscribeServiceRequest",
    "SubscribeServiceResponse",
]

R = TypeVar("R", bound=Response)


class Instance(msgspec.Struct, frozen=True, kw_only=True, rename="camel", omit_defaults=True):
    """An instance of a service.

    Attributes:
        instance_id: The id the server assigned.
        ip: The address of the instance.
        port: The port of the instance.
        weight: The share of traffic the instance receives.
        healthy: Whether the instance passes its health check.
        enabled: Whether the instance accepts traffic.
        ephemeral: Whether the instance lives only while its connection does.
        cluster_name: The cluster of the instance.
        service_name: The service, as `group@@name`.
        metadata: Free-form properties.
    """

    instance_id: str | None = None
    ip: str | None = None
    port: int = 0
    weight: float = 1.0
    healthy: bool = True
    enabled: bool = True
    ephemeral: bool = True
    cluster_name: str | None = None
    service_name: str | None = None
    metadata: dict[str, str] = msgspec.field(default_factory=dict)


class ServiceInfo(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """A service and its instances, as the server reports it.

    Attributes:
        name: The service name, without the group.
        group_name: The group.
        clusters: The clusters the instances were selected from, joined by commas.
        cache_millis: How long the client may keep the value, in milliseconds.
        hosts: The instances.
        last_ref_time: The time the server built the value, in milliseconds.
        checksum: A checksum of the value.
        all_ips: Whether `hosts` holds every instance, healthy or not.
        reach_protection_threshold: Whether the server returns unhealthy instances to protect the service.
    """

    name: str | None = None
    group_name: str | None = None
    clusters: str | None = None
    cache_millis: int = 1000
    hosts: list[Instance] = msgspec.field(default_factory=list)
    last_ref_time: int = 0
    checksum: str = ""
    all_ips: bool = False
    reach_protection_threshold: bool = False


class NamingFuzzyWatchContext(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """One service of a NamingFuzzyWatchSyncRequest.

    Attributes:
        service_key: The key of the service.
        changed_type: `ADD_SERVICE` or `DELETE_SERVICE`.
    """

    service_key: str | None = None
    changed_type: str | None = None


class _NamingRequest(Request[R], frozen=True):
    """The fields that identify a service in a request of the client."""

    namespace: str | None = None
    service_name: str | None = None
    group_name: str | None = None


class InstanceResponse(Response, frozen=True):
    """The answer to an InstanceRequest or a PersistentInstanceRequest.

    Attributes:
        type: The `type` of the request.
    """

    type: str | None = None


class InstanceRequest(_NamingRequest[InstanceResponse], frozen=True):
    """Registers or deregisters an ephemeral instance.

    Attributes:
        namespace: The namespace id.
        service_name: The service name.
        group_name: The group.
        type: `registerInstance` or `deregisterInstance`.
        instance: The instance.
    """

    type: str | None = None
    instance: Instance | None = None


class BatchInstanceResponse(InstanceResponse, frozen=True):
    """The answer to a BatchInstanceRequest."""


class BatchInstanceRequest(_NamingRequest[BatchInstanceResponse], frozen=True):
    """Registers several ephemeral instances of a service at once.

    Attributes:
        namespace: The namespace id.
        service_name: The service name.
        group_name: The group.
        type: `batchRegisterInstance`.
        instances: The instances.
    """

    type: str | None = None
    instances: list[Instance] | None = None


class PersistentInstanceRequest(_NamingRequest[InstanceResponse], frozen=True):
    """Registers or deregisters a persistent instance.

    Attributes:
        namespace: The namespace id.
        service_name: The service name.
        group_name: The group.
        type: `registerInstance` or `deregisterInstance`.
        instance: The instance.
    """

    type: str | None = None
    instance: Instance | None = None


class QueryServiceResponse(Response, frozen=True):
    """The answer to a ServiceQueryRequest.

    Attributes:
        service_info: The service.
    """

    service_info: ServiceInfo | None = None


class ServiceQueryRequest(_NamingRequest[QueryServiceResponse], frozen=True):
    """Reads a service.

    Attributes:
        namespace: The namespace id.
        service_name: The service name.
        group_name: The group.
        cluster: The clusters to select from, joined by commas.
        healthy_only: Whether to return only healthy instances.
        udp_port: The port for UDP pushes, which a gRPC client leaves at 0.
    """

    cluster: str | None = None
    healthy_only: bool = False
    udp_port: int = 0


class SubscribeServiceResponse(Response, frozen=True):
    """The answer to a SubscribeServiceRequest.

    Attributes:
        service_info: The service.
    """

    service_info: ServiceInfo | None = None


class SubscribeServiceRequest(_NamingRequest[SubscribeServiceResponse], frozen=True):
    """Subscribes to or unsubscribes from a service.

    Attributes:
        namespace: The namespace id.
        service_name: The service name.
        group_name: The group.
        subscribe: True to subscribe, False to unsubscribe.
        clusters: The clusters to select from, joined by commas.
    """

    subscribe: bool = False
    clusters: str | None = None


class NotifySubscriberResponse(Response, frozen=True):
    """The answer to a NotifySubscriberRequest."""


class NotifySubscriberRequest(Request[NotifySubscriberResponse], frozen=True):
    """Pushed by the server when a subscribed service changed.

    Attributes:
        namespace: The namespace id.
        service_name: The service name.
        group_name: The group.
        service_info: The new value of the service.
    """

    namespace: str | None = None
    service_name: str | None = None
    group_name: str | None = None
    service_info: ServiceInfo | None = None


class ServiceListResponse(Response, frozen=True):
    """The answer to a ServiceListRequest.

    Attributes:
        count: The number of services in the group.
        service_names: The services of the requested page.
    """

    count: int = 0
    service_names: list[str] | None = None


class ServiceListRequest(_NamingRequest[ServiceListResponse], frozen=True):
    """Lists the services of a group.

    Attributes:
        namespace: The namespace id.
        service_name: Unused, and empty in a request the Java client builds.
        group_name: The group.
        page_no: The page, starting at 1.
        page_size: The number of services per page.
        selector: A selector expression.
    """

    page_no: int = 0
    page_size: int = 0
    selector: str | None = None


class NamingFuzzyWatchResponse(Response, frozen=True):
    """The answer to a NamingFuzzyWatchRequest."""


class NamingFuzzyWatchRequest(Request[NamingFuzzyWatchResponse], frozen=True):
    """Starts or stops watching the services that match a pattern.

    Attributes:
        initializing: Whether this is the first request for the pattern on the connection.
        namespace: The namespace id.
        group_key_pattern: The pattern of the service keys to watch.
        received_group_keys: The service keys the client already knows.
        watch_type: `WATCH` or `CANCEL_WATCH`.
    """

    initializing: bool = False
    namespace: str | None = None
    group_key_pattern: str | None = None
    received_group_keys: list[str] | None = None
    watch_type: str | None = None


class NamingFuzzyWatchSyncResponse(Response, frozen=True):
    """A response type the server defines; the client answers a NamingFuzzyWatchSyncRequest with another."""


class NamingFuzzyWatchChangeNotifyResponse(Response, frozen=True):
    """The answer to a NamingFuzzyWatchChangeNotifyRequest and to a NamingFuzzyWatchSyncRequest."""


class NamingFuzzyWatchSyncRequest(Request[NamingFuzzyWatchChangeNotifyResponse], frozen=True):
    """Pushed by the server with the services that match a watched pattern.

    Attributes:
        sync_type: `FUZZY_WATCH_INIT_NOTIFY`, `FINISH_FUZZY_WATCH_INIT_NOTIFY` or `FUZZY_WATCH_DIFF_SYNC_NOTIFY`.
        group_key_pattern: The pattern the services match.
        contexts: The services of this batch.
        total_batch: The number of batches.
        current_batch: The index of this batch.
    """

    sync_type: str | None = None
    group_key_pattern: str | None = None
    contexts: list[NamingFuzzyWatchContext] | None = None
    total_batch: int = 0
    current_batch: int = 0


class NamingFuzzyWatchChangeNotifyRequest(Request[NamingFuzzyWatchChangeNotifyResponse], frozen=True):
    """Pushed by the server when a service of a watched pattern changed.

    Attributes:
        sync_type: `FUZZY_WATCH_RESOURCE_CHANGED`.
        service_key: The key of the service.
        changed_type: `ADD_SERVICE`, `DELETE_SERVICE`, `INSTANCE_CHANGED` or `HEART_BEAT`.
    """

    sync_type: str | None = None
    service_key: str | None = None
    changed_type: str | None = None
