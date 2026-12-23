"""Registrations, the ephemeral instances that the open `register` blocks keep on the server."""

import logging
from collections.abc import AsyncGenerator, Iterable, Sequence
from contextlib import asynccontextmanager
from typing import Any, cast

from asyncnacos.core.reconcile import Reconciler
from asyncnacos.exceptions import NacosError
from asyncnacos.protocol import Request, Resource
from asyncnacos.protocol.messages import naming as wire
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.backoff import Backoff

from .models import Instance, ServiceKey

__all__ = ["Registrations", "to_wire"]

_logger = logging.getLogger(__name__)

_REGISTER = "registerInstance"
_BATCH_REGISTER = "batchRegisterInstance"
_DEREGISTER = "deregisterInstance"


def to_wire(instance: Instance, *, ephemeral: bool) -> wire.Instance:
    """Return the wire form of an instance that the client registers."""
    return wire.Instance(
        ip=instance.ip,
        port=instance.port,
        weight=instance.weight,
        enabled=instance.enabled,
        ephemeral=ephemeral,
        cluster_name=instance.cluster,
        metadata=dict(instance.metadata),
    )


class Registrations:
    """The ephemeral instances of the open `register` blocks of a client, kept on every session.

    A connection holds one registration per service. A register request replaces it whole, and a deregister request
    removes it whole, whatever instance it names. So the client registers the union of the instances of all open
    blocks of a service: one instance with a register request, several with a batch, none with a deregistration.
    Like the server, it tells instances apart by address, port and cluster. If two blocks describe the same
    instance, the block opened later wins.

    A Reconciler alone sends the requests. It sends the union of every service on each new session, because a new
    connection holds nothing. After a request that failed, it sends the union once more `RESYNC` seconds later,
    because the failed request may still reach the server after newer ones.

    Otherwise a registration is sent only when it changes. The server pushes the service to all of its subscribers
    after each registration, even when nothing changed, as the 3.3.1 server shows; see
    alibaba/nacos@3.3.1:naming/src/main/java/com/alibaba/nacos/naming/core/v2/index/ClientServiceIndexesManager.java:136
    """

    def __init__(self, rpc: Rpc, *, namespace: str, backoff: Backoff, timeout: float) -> None:
        """Start without registrations.

        Args:
            rpc: The transport.
            namespace: The namespace of the requests, `public` for the public one.
            backoff: The delays between failed registrations in the background.
            timeout: Seconds that entering a block, and leaving it normally, wait for the server to take the new
                union.
        """
        self._rpc = rpc
        self._namespace = namespace
        self._timeout = timeout
        # The instances of each open block, in the order the blocks opened, under a handle of its own: two blocks
        # may register equal instances.
        self._blocks: dict[ServiceKey, dict[object, tuple[Instance, ...]]] = {}
        self._wanted: dict[ServiceKey, tuple[Instance, ...]] = {}
        self._reconciler = Reconciler(
            self._sync,
            self._wanted,
            action="register the instances",
            release="deregister the instances",
            backoff=backoff,
            refresh=False,
        )

    @asynccontextmanager
    async def register(self, key: ServiceKey, instances: tuple[Instance, ...]) -> AsyncGenerator[None]:
        """Keep `instances` registered while the block runs; see `NamingClient.register`."""
        block = self._add(key, instances)
        try:
            await self._reconciler.settled(key, self._timeout)
            yield
        except BaseException:
            self._remove(key, block)
            raise
        self._remove(key, block)
        try:
            await self._reconciler.settled(key, self._timeout)
        except NacosError as exc:
            _logger.warning(
                "Could not update the instances of %s in group %s; retrying in the background: %s",
                key.service,
                key.group,
                exc.message,
            )

    async def serve(self, session: Session) -> None:
        """Register the instances of every service on `session`, then each change, until cancelled."""
        await self._reconciler.serve(session)

    def _add(self, key: ServiceKey, instances: tuple[Instance, ...]) -> object:
        """Add a block that registers `instances`, and return the handle that removes it."""
        block = object()
        self._blocks.setdefault(key, {})[block] = instances
        self._wanted[key] = _union(self._blocks[key].values())
        self._reconciler.mark(key)
        return block

    def _remove(self, key: ServiceKey, block: object) -> None:
        blocks = self._blocks[key]
        del blocks[block]
        if blocks:
            self._wanted[key] = _union(blocks.values())
        else:
            del self._blocks[key]
            del self._wanted[key]
        self._reconciler.mark(key)

    async def _sync(self, session: Session, key: ServiceKey, instances: tuple[Instance, ...] | None) -> None:
        """Send the union of the open blocks of `key` on `session`.

        A deregistration must name an instance, no matter which, so it names one of those sent last.
        """
        # The session is asked to deregister only a service that it was sent, which the reconciler remembers.
        held = instances or cast("tuple[Instance, ...]", self._reconciler.last(key))
        resource = Resource(module="naming", namespace=self._namespace, group=key.group, name=key.service)
        request = self._request(key, held if instances else held[:1], register=instances is not None)
        await self._rpc.request(request, resource=resource, session=session)
        if instances is None:
            _logger.debug("Deregistered the instances of %s in group %s", key.service, key.group)
        else:
            _logger.debug("Registered %d instances of %s in group %s", len(instances), key.service, key.group)

    def _request(self, key: ServiceKey, instances: Sequence[Instance], *, register: bool) -> Request[Any]:
        if len(instances) > 1:
            return wire.BatchInstanceRequest(
                namespace=self._namespace,
                service_name=key.service,
                group_name=key.group,
                type=_BATCH_REGISTER,
                instances=[to_wire(instance, ephemeral=True) for instance in instances],
            )
        return wire.InstanceRequest(
            namespace=self._namespace,
            service_name=key.service,
            group_name=key.group,
            type=_REGISTER if register else _DEREGISTER,
            instance=to_wire(instances[0], ephemeral=True),
        )


def _union(blocks: Iterable[tuple[Instance, ...]]) -> tuple[Instance, ...]:
    union = {(instance.ip, instance.port, instance.cluster): instance for block in blocks for instance in block}
    return tuple(union.values())
