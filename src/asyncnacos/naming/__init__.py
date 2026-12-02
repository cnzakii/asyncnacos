"""The naming service: NamingClient, its models and the selection of one instance."""

from .client import NamingClient
from .models import (
    DEFAULT_CLUSTER,
    DEFAULT_GROUP,
    Balancer,
    Instance,
    InstancePredicate,
    Page,
    ServiceInfo,
    ServiceInstance,
    ServiceKey,
    ServiceKeyEvent,
    weighted_random,
)

__all__ = [
    "DEFAULT_CLUSTER",
    "DEFAULT_GROUP",
    "Balancer",
    "Instance",
    "InstancePredicate",
    "NamingClient",
    "Page",
    "ServiceInfo",
    "ServiceInstance",
    "ServiceKey",
    "ServiceKeyEvent",
    "weighted_random",
]
