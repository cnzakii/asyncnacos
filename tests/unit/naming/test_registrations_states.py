"""Registrations under any sequence of overlapping blocks, failures, held requests, session changes and waits."""

import anyio
import pytest
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, consumes, invariant, precondition, rule
from support.fake_rpc import FakeRpc
from support.helpers import unanswered
from support.stateful import STATEFUL, AsyncMachine

from asyncnacos.core.sessions import each_session
from asyncnacos.exceptions import NacosError, ServerError, UnavailableError
from asyncnacos.naming.models import Instance, ServiceKey
from asyncnacos.naming.registrations import Registrations, to_wire
from asyncnacos.protocol import Response
from asyncnacos.protocol.messages import naming as wire
from asyncnacos.transport.rpc import Session
from asyncnacos.utils.backoff import Backoff

_ORDERS, _USERS = ServiceKey(service="orders", group="g"), ServiceKey(service="users", group="g")
# Mostly one service, so that its blocks overlap; the other shows that they share nothing with it.
_SERVICES = st.sampled_from([_ORDERS, _ORDERS, _ORDERS, _USERS])
# One instance described in two ways, the same address in another cluster, and another instance.
_INSTANCES = st.sampled_from(
    [
        Instance(ip="10.0.0.1", port=1),
        Instance(ip="10.0.0.1", port=1, weight=2.0),
        Instance(ip="10.0.0.1", port=1, cluster="blue"),
        Instance(ip="10.0.0.2", port=2),
    ]
)
# Delays that the clock holds exactly, so that a retry is due at a time the machine can name.
_BACKOFF = Backoff(initial=1, maximum=4, jitter=0)

_Identity = tuple[str | None, int, str | None]
"""What tells two instances of a service apart: address, port and cluster."""


class _Left(Exception):
    """Raised in a block that leaves by an exception."""


class _Block:
    """One `register` block: entering until its instances are sent, inside until told to leave, then out."""

    def __init__(self, key: ServiceKey, instances: tuple[Instance, ...]) -> None:
        self.key = key
        self.instances = instances
        self.state = "entering"
        self.how = ""
        self.leave = anyio.Event()
        self.scope = anyio.CancelScope()


class RegistrationsMachine(AsyncMachine):
    """Registrations that follow the sessions of a FakeRpc, whose requests a server of the machine answers.

    A session holds one registration per service, as a connection of a real server does: a register or batch
    request replaces it whole and a deregister request removes it. The machine answers the requests well, or fails
    them: it refuses them, gives no answer, loses the answer after the request took effect, or holds them until
    they are answered otherwise, and then lets the newest through first, as a server may handle in any order the
    requests it has at once. An answer comes once the client follows the session of its request, as one that
    crosses a network does.
    """

    blocks = Bundle("blocks")
    # Whether to pass over the bug that the test at the end of this module pins, until it is fixed.
    lenient = True

    def __init__(self) -> None:
        super().__init__()
        self.server: dict[str, dict[ServiceKey, list[wire.Instance]]] = {}
        self.followed: dict[str, anyio.Event] = {}
        # The services that the pinned bug may leave on a session: a block left them by an exception while no
        # session was there, and a request then waiting for one may register them on the next.
        self.unmarked: set[ServiceKey] = set()
        self.opened: list[_Block] = []
        self.how = "well"
        self.held: list[anyio.Event] = []
        # Whether nothing failed since the last `quiesce`.
        self.clean = True

        self.run(self._start())

    async def _start(self) -> None:
        self.fake = FakeRpc()
        self.fake.answer(wire.InstanceRequest, self._instance)
        self.fake.answer(wire.BatchInstanceRequest, self._batch)
        self.registrations = Registrations(self.fake, namespace="public", backoff=_BACKOFF, timeout=2.0)
        self.spawn(self._serve)

    @rule(target=blocks, key=_SERVICES, instances=st.lists(_INSTANCES, min_size=1, max_size=3).map(tuple))
    def register(self, key: ServiceKey, instances: tuple[Instance, ...]) -> _Block:
        async def register() -> _Block:
            block = _Block(key, instances)
            self.opened.append(block)
            self.spawn(self._hold, block)
            return block

        return self.run(register())

    @rule(block=consumes(blocks), how=st.sampled_from(["normally", "by an exception", "by a cancellation"]))
    def leave(self, block: _Block, how: str) -> None:
        async def leave() -> None:
            if block.state == "out":
                return
            if how == "by a cancellation" or block.state == "entering":
                block.scope.cancel()
            else:
                block.how = how
                block.leave.set()
            block.state = "leaving"

        self.run(leave())

    @rule(how=st.sampled_from(["well", "held", "refused", "down", "lost"]))
    def answer(self, how: str) -> None:
        """Answer the requests from now on: well, or as one of the failures of the machine."""

        async def answer() -> None:
            self.how = how
            while self.held and how != "held":
                self.held.pop().set()

        self.run(answer())
        self.clean = self.clean and how == "well"

    @rule()
    def connect(self) -> None:
        async def connect() -> None:
            session = self.fake.connect()
            self.server[session.id] = {}
            self.followed[session.id] = anyio.Event()

        waiting = {block.key for block in self.opened if block.state in ("entering", "leaving")}
        self.run(connect())
        # A session that no request waited for holds only what it was sent since.
        self.unmarked &= waiting

    @precondition(lambda self: self.fake.session is not None)
    @rule()
    def drop(self) -> None:
        async def drop() -> None:
            self.fake.drop()

        self.run(drop())

    @rule(seconds=st.sampled_from([0.5, 1.0, 2.0, 4.0]))
    def wait(self, seconds: float) -> None:
        self.advance(seconds)

    @rule()
    def quiesce(self) -> None:
        """Once nothing fails, one longest backoff brings the session to the union of the open blocks."""
        self.answer("well")
        self.advance(_BACKOFF.maximum)
        self.clean = True

    @invariant()
    def the_session_holds_the_union_of_the_open_blocks_while_nothing_fails(self) -> None:
        """Of two descriptions of one instance, that of the block opened later is held; nothing once all left."""
        session = self.fake.session
        if not self.clean or session is None:
            return
        union: dict[ServiceKey, dict[_Identity, wire.Instance]] = {}
        for block in self.opened:
            if block.state in ("entering", "inside"):
                for instance in map(_sent, block.instances):
                    union.setdefault(block.key, {})[_identity(instance)] = instance
        holds = {key: held for key, held in self.server[session.id].items() if key not in self.unmarked}
        for key in self.unmarked:
            union.pop(key, None)
        assert {key: {_identity(instance): instance for instance in held} for key, held in holds.items()} == union
        assert all(len(holds[key]) == len(union[key]) for key in holds), f"An instance is held twice: {holds}"

    async def _serve(self) -> None:
        async def follow(session: Session) -> None:
            self.followed[session.id].set()
            await self.registrations.serve(session)

        async with self.fake.open(unanswered) as rpc:
            await each_session(rpc, follow)

    async def _hold(self, block: _Block) -> None:
        normally = False
        try:
            with block.scope:
                async with self.registrations.register(block.key, block.instances):
                    block.state = "inside"
                    await block.leave.wait()
                    if block.how == "by an exception":
                        raise _Left
                normally = True
        except _Left:
            pass
        except NacosError as exc:
            # Only entering fails a block, with what the server answered.
            if block.state != "entering":
                self.problem(f"A block of {block.key.service} got {exc!r} after it had entered")
        finally:
            block.state = "out"
            if self.lenient and not normally and self.fake.session is None:
                self.unmarked.add(block.key)

    async def _instance(self, request: wire.InstanceRequest) -> Response | NacosError:
        instances = [] if request.type == "deregisterInstance" or request.instance is None else [request.instance]
        return await self._answer(request, instances) or wire.InstanceResponse(type=request.type)

    async def _batch(self, request: wire.BatchInstanceRequest) -> Response | NacosError:
        return await self._answer(request, request.instances or []) or wire.BatchInstanceResponse(type=request.type)

    async def _answer(
        self, request: wire.InstanceRequest | wire.BatchInstanceRequest, instances: list[wire.Instance]
    ) -> NacosError | None:
        # The fake records a request, then answers it before awaiting anything, so the last one is this one.
        session = self.fake.sent[-1].session
        key = ServiceKey(service=request.service_name or "", group=request.group_name or "")
        await self.followed[session].wait()
        if self.how == "held":
            self.held.append(held := anyio.Event())
            await held.wait()
        error = self.how
        if error == "refused":
            return ServerError("refused", code=500)
        if error == "down":
            return UnavailableError("down")
        if instances:
            self.server[session][key] = instances
        else:
            self.server[session].pop(key, None)
        return UnavailableError("the answer was lost") if error == "lost" else None


def _sent(instance: Instance) -> wire.Instance:
    return to_wire(instance, ephemeral=True)


def _identity(instance: wire.Instance) -> _Identity:
    return (instance.ip, instance.port, instance.cluster_name)


RegistrationsMachine.TestCase.settings = STATEFUL
TestRegistrations = RegistrationsMachine.TestCase


class _Strict(RegistrationsMachine):
    lenient = False


@pytest.mark.xfail(
    strict=True,
    reason="Reconciler.serve drops the marks made before it starts, while a request sent before may still reach its "
    "session: the update of a block that left while disconnected, waiting for a session with the union it read, "
    "registers on the next session the instances of a block that left by an exception meanwhile, for good",
)
def test_the_last_block_that_leaves_by_an_exception_while_disconnected_leaves_nothing_on_the_next_session() -> None:
    state = _Strict()
    try:
        instance = Instance(ip="10.0.0.1", port=1)
        state.connect()
        first = state.register(key=_ORDERS, instances=(instance,))
        second = state.register(key=_ORDERS, instances=(instance,))
        state.drop()
        state.leave(block=second, how="normally")
        state.leave(block=first, how="by an exception")
        state.connect()
        state.the_session_holds_the_union_of_the_open_blocks_while_nothing_fails()
    finally:
        state.teardown()
