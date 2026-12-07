"""Registrations, the ephemeral instances that the open `register` blocks keep on the server."""

import logging
from collections.abc import AsyncGenerator, Iterable, Sequence
from contextlib import asynccontextmanager
from typing import Any, NoReturn

import anyio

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

    A connection holds one registration per service, which each register request replaces whole and a
    deregister request removes whatever instance it names. So the server is always sent the union of the
    instances of the open blocks of a service: one instance as a register request, several as a batch, none as
    a deregistration. Instances are told apart by address, port and cluster, as the server does; of two
    descriptions of one instance, the block opened later wins. Each new session is sent the union of every
    service again, because a new connection holds nothing.
    """

    def __init__(self, rpc: Rpc, *, namespace: str, backoff: Backoff, timeout: float) -> None:
        """Start without registrations.

        Args:
            rpc: The transport.
            namespace: The namespace of the requests, `public` for the public one.
            backoff: The delays between failed registrations in the background.
            timeout: Seconds that leaving a block normally waits for the server to take the new union.
        """
        self._rpc = rpc
        self._namespace = namespace
        self._timeout = timeout
        # The instances of each open block, in the order the blocks opened, under a handle of its own: two blocks
        # may register equal instances.
        self._blocks: dict[ServiceKey, dict[object, tuple[Instance, ...]]] = {}
        self._wanted: dict[ServiceKey, tuple[Instance, ...]] = {}
        # An instance the server may hold of each service; a deregistration has to name one.
        self._named: dict[ServiceKey, Instance] = {}
        self._reconciler = Reconciler(self._sync, self._wanted, action="register the instances", backoff=backoff)

    @asynccontextmanager
    async def register(self, key: ServiceKey, instances: tuple[Instance, ...]) -> AsyncGenerator[None]:
        """Keep `instances` registered while the block runs; see `NamingClient.register`."""
        block = self._add(key, instances)
        try:
            async with self._reconciler.locked(key):
                await self._send(key)
            yield
        except BaseException:
            self._remove(key, block)
            self._reconciler.mark(key)
            raise
        self._remove(key, block)
        await self._update(key)

    async def serve(self, session: Session) -> NoReturn:
        """Register the instances of every service on `session`, then each change, until cancelled."""
        return await self._reconciler.serve(session)

    def _add(self, key: ServiceKey, instances: tuple[Instance, ...]) -> object:
        """Count a block that registers `instances` in, and return the handle that counts it out."""
        block = object()
        self._blocks.setdefault(key, {})[block] = instances
        self._named[key] = instances[0]
        self._wanted[key] = _union(self._blocks[key].values())
        return block

    def _remove(self, key: ServiceKey, block: object) -> None:
        blocks = self._blocks[key]
        del blocks[block]
        if blocks:
            self._wanted[key] = _union(blocks.values())
        else:
            del self._blocks[key]
            del self._wanted[key]

    async def _update(self, key: ServiceKey) -> None:
        sent = False
        try:
            with anyio.move_on_after(self._timeout):
                async with self._reconciler.locked(key):
                    await self._send(key)
                sent = True
        except NacosError as exc:
            _logger.warning(
                "Could not update the instances of %s in group %s; retrying in the background: %s",
                key.service,
                key.group,
                exc.message,
            )
        finally:
            if not sent:
                self._reconciler.mark(key)

    async def _sync(self, session: Session, key: ServiceKey, instances: tuple[Instance, ...] | None) -> None:
        await self._send(key)

    async def _send(self, key: ServiceKey) -> None:
        """Send the union of the open blocks of `key`, which the caller holds the lock of."""
        instances = self._wanted.get(key, ())
        named = self._named.get(key)
        if named is None:
            return

        resource = Resource(module="naming", namespace=self._namespace, group=key.group, name=key.service)
        request = self._request(key, instances or (named,), register=bool(instances))
        await self._rpc.request(request, resource=resource)
        if instances:
            _logger.debug("Registered %d instances of %s in group %s", len(instances), key.service, key.group)
            return
        _logger.debug("Deregistered the instances of %s in group %s", key.service, key.group)
        if key not in self._wanted:
            del self._named[key]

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
