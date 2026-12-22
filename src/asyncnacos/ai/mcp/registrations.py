"""Registrations, the addresses that the open `register` blocks keep on the server."""

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import cast

from asyncnacos.core.reconcile import Reconciler
from asyncnacos.exceptions import NacosError, ServerError, UnsupportedError
from asyncnacos.protocol.abilities import MCP
from asyncnacos.protocol.messages import mcp as wire
from asyncnacos.transport.rpc import Rpc, Session
from asyncnacos.utils.backoff import Backoff

from .models import ServerKey
from .subscriptions import NOT_FOUND, UNSUPPORTED, resource

__all__ = ["Registrations"]

_logger = logging.getLogger(__name__)

_REGISTER = "registerEndpoint"
_DEREGISTER = "deregisterEndpoint"


class Registrations:
    """The addresses of the open `register` blocks of a client, kept on every session.

    The server keeps the addresses of one version of an MCP server as the ephemeral instances of a service of
    its own, of which a connection holds one: a second register request replaces the first without a word, as
    the 3.3.1 server shows. So a client has one block per MCP server and version, and a Reconciler alone sends
    its address: on each new session, because a new connection holds nothing, and once more `RESYNC` seconds
    after a request that failed, which may still reach the server after the ones that followed it; see
    Reconciler. Otherwise an address is sent only when its block opens, because the server pushes the service to
    its subscribers each time, as it does for the instances of the naming service.
    """

    def __init__(self, rpc: Rpc, *, namespace: str, backoff: Backoff, timeout: float) -> None:
        """Start without registrations.

        Args:
            rpc: The transport.
            namespace: The namespace of the requests, `public` for the public one.
            backoff: The delays between failed registrations in the background.
            timeout: Seconds that entering a block, and leaving it normally, wait for the server.
        """
        self._rpc = rpc
        self._namespace = namespace
        self._timeout = timeout
        # The address of the open block of each MCP server and version.
        self._wanted: dict[ServerKey, tuple[str, int]] = {}
        self._reconciler = Reconciler(
            self._sync,
            self._wanted,
            action="register the endpoint",
            release="deregister the endpoint",
            backoff=backoff,
            refresh=False,
        )

    @asynccontextmanager
    async def register(self, key: ServerKey, ip: str, port: int) -> AsyncGenerator[None]:
        """Keep an address registered while the block runs; see `McpRegistryClient.register`."""
        if key in self._wanted:
            raise RuntimeError(
                f"Version {key.version} of MCP server {key.name} has an open register block already, "
                "and a connection holds one address of it"
            )
        self._wanted[key] = (ip, port)
        self._reconciler.mark(key)
        try:
            await self._reconciler.settled(key, self._timeout)
            yield
        except BaseException:
            self._remove(key)
            raise
        self._remove(key)
        try:
            await self._reconciler.settled(key, self._timeout)
        except NacosError as exc:
            _logger.warning(
                "Could not deregister the endpoint of version %s of MCP server %s; retrying in the background: %s",
                key.version,
                key.name,
                exc.message,
            )

    async def serve(self, session: Session) -> None:
        """Register the address of every open block on `session`, then each change, until cancelled."""
        await self._reconciler.serve(session)

    def _remove(self, key: ServerKey) -> None:
        del self._wanted[key]
        self._reconciler.mark(key)

    async def _sync(self, session: Session, key: ServerKey, address: tuple[str, int] | None) -> None:
        """Register `address` on `session`, or deregister the address sent last when it is None.

        Raises:
            UnsupportedError: The server of the session has no MCP registry.
        """
        if not session.abilities.get(MCP, False):
            if address is None:
                return
            raise UnsupportedError(UNSUPPORTED)
        # The session is asked to deregister only an address that it was sent, which the reconciler remembers.
        held = address or cast("tuple[str, int]", self._reconciler.last(key))
        request = wire.McpServerEndpointRequest(
            namespace_id=self._namespace,
            mcp_name=key.name,
            address=held[0],
            port=held[1],
            version=key.version,
            type=_DEREGISTER if address is None else _REGISTER,
        )
        try:
            await self._rpc.request(request, resource=resource(self._namespace, key), session=session)
        except ServerError as exc:
            # Without the MCP server, or the version, the server has no address of it to remove, and never will.
            if address is not None or exc.code != NOT_FOUND:
                raise
        _logger.debug(
            "%s %s:%d for version %s of MCP server %s",
            "Deregistered" if address is None else "Registered",
            *held,
            key.version,
            key.name,
        )
