"""FakeNamingServer: the naming service of a Nacos server, answering the requests of a FakeRpc."""

import anyio

from asyncnacos.exceptions import NacosError
from asyncnacos.protocol.messages.naming import (
    BatchInstanceRequest,
    BatchInstanceResponse,
    Instance,
    InstanceRequest,
    InstanceResponse,
    QueryServiceResponse,
    ServiceInfo,
    ServiceQueryRequest,
    SubscribeServiceRequest,
    SubscribeServiceResponse,
)

from .fake_rpc import FakeRpc

__all__ = ["FakeNamingServer"]

Key = tuple[str, str]
"""A service as `(group, service)`."""


class FakeNamingServer:
    """What a Nacos server holds for each session of a FakeRpc, as a real server holds it per connection.

    A session holds one registration per service: a register or batch request replaces it whole and a
    deregister request removes it whatever instance it names. Queries and subscriptions answer with the
    instances in `services`. While `held` is not set, register, batch and subscribe requests wait for it after
    being recorded; it is set by default. Each of them first fails with the next error of `failures`, if any,
    then with the error of its service in `refusing`, if any.

    Attributes:
        registered: The `(ip, port)` pairs each session holds of each service.
        subscribed: The services each session subscribes to.
        services: The instances of each service that queries and subscriptions return.
        last_ref_time: The `lastRefTime` of the values the server sends.
        held: Lets register, batch and subscribe requests through.
        failures: The errors that the next register, batch and subscribe requests fail with, in order.
        refusing: The error that every register, batch and subscribe request of a service fails with.
    """

    def __init__(self, rpc: FakeRpc) -> None:
        self.registered: dict[str, dict[Key, list[tuple[str, int]]]] = {}
        self.subscribed: dict[str, set[Key]] = {}
        self.services: dict[Key, list[Instance]] = {}
        self.last_ref_time = 1
        self.held = anyio.Event()
        self.held.set()
        self.failures: list[NacosError] = []
        self.refusing: dict[Key, NacosError] = {}
        self._rpc = rpc
        rpc.answer(InstanceRequest, self._instance)
        rpc.answer(BatchInstanceRequest, self._batch)
        rpc.answer(SubscribeServiceRequest, self._subscribe)
        rpc.answer(ServiceQueryRequest, self._query)

    def info(self, group: str, service: str) -> ServiceInfo:
        """Return the value the server sends of a service, as of now."""
        hosts = self.services.get((group, service), [])
        return ServiceInfo(name=service, group_name=group, hosts=hosts, last_ref_time=self.last_ref_time)

    def holding(self, session: str) -> dict[Key, list[tuple[str, int]]]:
        """Return what a session holds, without the services it holds nothing of."""
        return {key: value for key, value in self.registered.get(session, {}).items() if value}

    async def _instance(self, request: InstanceRequest) -> InstanceResponse | NacosError:
        held = self.registered.setdefault(self._session(), {})
        await self.held.wait()
        if self.failures:
            return self.failures.pop(0)
        key = (request.group_name or "", request.service_name or "")
        if key in self.refusing:
            return self.refusing[key]
        instance = request.instance or Instance()
        if request.type == "deregisterInstance":
            held.pop(key, None)
        else:
            held[key] = [(instance.ip or "", instance.port)]
        return InstanceResponse(type=request.type)

    async def _batch(self, request: BatchInstanceRequest) -> BatchInstanceResponse | NacosError:
        held = self.registered.setdefault(self._session(), {})
        await self.held.wait()
        if self.failures:
            return self.failures.pop(0)
        key = (request.group_name or "", request.service_name or "")
        if key in self.refusing:
            return self.refusing[key]
        held[key] = [(instance.ip or "", instance.port) for instance in request.instances or ()]
        return BatchInstanceResponse(type=request.type)

    async def _subscribe(self, request: SubscribeServiceRequest) -> SubscribeServiceResponse | NacosError:
        subscribed = self.subscribed.setdefault(self._session(), set())
        await self.held.wait()
        if self.failures:
            return self.failures.pop(0)
        key = (request.group_name or "", request.service_name or "")
        if key in self.refusing:
            return self.refusing[key]
        if request.subscribe:
            subscribed.add(key)
        else:
            subscribed.discard(key)
        return SubscribeServiceResponse(service_info=self.info(*key))

    def _query(self, request: ServiceQueryRequest) -> QueryServiceResponse:
        return QueryServiceResponse(service_info=self.info(request.group_name or "", request.service_name or ""))

    def _session(self) -> str:
        # The fake records a request, then answers it before awaiting anything, so the last one is this one.
        return self._rpc.sent[-1].session
