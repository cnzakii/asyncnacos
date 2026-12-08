"""An explicit-state model check of the lock protocol: the clients of `asyncnacos.lock` against a Nacos 3.3 server.

The model is written from the code, not imported from it: `Rules` follows the lock module of Nacos 3.3.1, cited as
`File.java:line` under alibaba/nacos@3.3.1:lock/src/main/java/com/alibaba/nacos/lock, and `Client` follows
`Acquisition` and `Locks` of `src/asyncnacos/lock/client.py`, `Holdings` and `Lease` of `lease.py`, and the policy
of `Reconciler` in `src/asyncnacos/core/reconcile.py` for what a session undoes, cited by the name of what it
follows. A change of either side needs the same change here.

Scope: one key; one acquisition per client process (`LockClient.lock` or `try_acquire`), with the owners it asks as,
its lease, its renewals, its release and what its session undoes in the background; one connection per process at a
time, reconnecting after a loss; the server's queue, notifications, expiry and connection cleanup. Time advances in
integer ticks, scaled so that the request timeout, the session timeout, the poll and the backoff take 1 tick, the
renewal interval 1 tick for the TTL of 3 ticks (the ratios of the defaults: 3 s, 3 s, 5 s, 10 s, 30 s), and a
waiter's wait time 3 polls.

Nondeterminism: the server applies the requests in flight in any order, as gRPC unary calls on one connection
complete in any order; an answer reaches its caller in the step that applies the request, or never when the caller
timed out first, and a caller may wait through one tick per `late` budget so that it times out, after which the
server may still apply its request within that tick, also after the requests that its caller sent to undo it
(`stale_acquires`); notifications are delivered or lost; a connection closes on the server first, dropping what is
in flight to the client, or on the client first, as after a failed health check; requests accepted before a close
may still apply after the server's cleanup (`late_apply`); blocks end normally or by an exception at any time; a
client may close; the server may answer an ACQUIRE with an error after applying it or not.

Urgency: a client timer fires at its deadline before time moves on (a responsive event loop; a body that blocks the
loop is the documented "cancelled only at an await" caveat), and so do the server's scanner, its cleanup of a closed
connection and its noticing a connection that its client closed, which take well under a tick. A client may take any
number of ticks to notice that the server closed its connection, and to reconnect.

The exploration is a breadth-first search, so every trace is a shortest one; `pytest -s` prints them. Liveness is
checked as "every acquisition ends in a fair continuation": from every state at the horizon, the network recovers
(no more losses, errors or lost notifications, every request answered in time, every block ends) and every
acquisition must end within a bounded number of steps. Set ASYNCNACOS_MODEL_EXHAUSTIVE=1 to also run the larger
configurations, the largest of which took 36 seconds, 1.6 million states and 1.2 GB when this was written.
"""

import os
import re
import time
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from typing import Any, NamedTuple

import pytest

EXHAUSTIVE = os.environ.get("ASYNCNACOS_MODEL_EXHAUSTIVE") == "1"
NONE = -1


@dataclass(frozen=True)
class Config:
    """One configuration of the model."""

    modes: tuple[str, ...] = ("lock", "lock")  # one acquisition per process: LockClient.lock or try_acquire
    ttl: int = 3
    renew_every: int = 2  # `Lease._keep`: min(ttl / 3, renew_every), 10 s scaled
    poll: int = 1
    queued_polls: int = 3  # `_QUEUED_POLLS`
    request_timeout: int = 1
    session_timeout: int = 1  # the timeout of the client, which is also all that a try_acquire takes
    backoff: int = 0  # the first delays of Backoff, 0.1 s and up, are far below a tick
    lock_timeout: int | None = None  # LockClient.lock(timeout=...)
    horizon: int = 6
    drops: int = 1  # connection losses, each closing one connection on the server or on the client first
    errors: int = 0  # error answers to an ACQUIRE, as a Raft write that timed out, applied or not
    late: int = 1  # ticks that may pass while a caller waits for an answer, so that it times out
    closes: int = 0  # LockClient closes while acquisitions run
    lose_notifications: bool = True
    raises: bool = True  # blocks may end by an exception, which leaves the release to the background
    late_apply: bool = True  # a request accepted before its connection closed may apply after the cleanup
    server_max_ttl: int | None = None  # nacos.lock.max_expire_time below the TTL a client asks for
    # An ACQUIRE whose caller gave up may apply after the RELEASE or the CANCEL_WAIT that its caller sent to undo it;
    # when false, one that has not applied before either of them is lost.
    stale_acquires: bool = True

    @property
    def interval(self) -> int:
        return max(1, min(self.ttl // 3, self.renew_every))

    @property
    def wait_time(self) -> int:
        return self.poll * self.queued_polls


class Server(NamedTuple):
    """The lock on the server, `AbstractAtomicLock.java` and `NonReentrantAtomicLock.java`, and the connections it knows."""

    owner: int  # the owner holding it, or NONE
    owner_conn: int
    end: int  # expiredTimestamp
    queue: tuple[tuple[int, int, int], ...]  # WaitEntry(owner, connectionId, waitDeadline), in order
    alive: frozenset[int]  # registered connections
    closed: frozenset[int]  # connections the server closed, whose requests it answers with UNREGISTERED
    pending: frozenset[int]  # closed connections whose CLEANUP_CONNECTION has not applied yet


class Acquisition(NamedTuple):
    """The task running `Acquisition.run` for `Locks.lock` or `Locks.try_acquire`, then the lease and its block."""

    pc: str  # session, ask, undo, wait, held, releasing, done
    # The owner it asks as, `Acquisition._owner`: the number of its process at first, plus the number of processes
    # for each new owner, so that an owner modulo the number of processes is its process.
    owner: int
    state: str  # `Acquisition._state` when no request is on its way, else the one before it: joining, waiting, head
    holdings: int  # the session that the owner last asked on, `Acquisition._holdings`, then that of the lease
    woken: bool  # the event of the owner in `Holdings.waiters`
    t: int  # the deadline of the current wait: session, request, poll or release
    sent: int  # when the last ACQUIRE, then the last RENEW, was sent: `Acquisition._sent`, then `Lease._sent`
    expires: int  # Lease._expires
    renew_at: int  # when `Lease._keep` renews next, or NONE while a renewal is on the way
    renewing: bool
    result: str


class Process(NamedTuple):
    """One LockClient: its connection, what its `Holdings` undo and its acquisition."""

    conn: int  # the session that `Locks._serve_session` serves, or NONE while reconnecting
    closed: bool
    # What `Holdings.undo` gave the Reconciler of `Locks` to take back, sorted: (operation, owner, deadline, when the
    # request on its way times out).
    undoing: tuple[tuple[str, int, int, int], ...]
    acq: Acquisition


class State(NamedTuple):
    now: int
    server: Server
    procs: tuple[Process, ...]
    net: tuple[tuple, ...]  # sorted messages in flight, see `Network`
    drops: int
    errors: int
    closes: int
    conns: int  # the next connection id
    late: int  # how many more ticks may pass while a caller waits for an answer, which then times out


Step = tuple[str, str, State]  # (kind, label, next state); the kind selects the steps of a fair continuation


def _at(items: tuple, index: int, value: object) -> tuple:
    return (*items[:index], value, *items[index + 1 :])


class Network:
    """Messages in flight, as a sorted tuple so that equal multisets are equal states.

    ("q", conn, owner, channel, operation, argument, awaited): a request; `awaited` turns false when the caller
    stopped waiting, after which the server may still apply it but its answer is dropped. The answer of a request
    reaches its caller in the step that applies it, or never, when the caller timed out first: a late answer and a
    lost one look the same to a caller that gave up. ("n", conn, owner, "notify"): a LockNotificationRequest, which
    `Model.settle` delivers or loses at once, as the order of pushes on the stream matters to nothing here.
    """

    @staticmethod
    def put(s: State, message: tuple) -> State:
        return s._replace(net=tuple(sorted((*s.net, message))))

    @staticmethod
    def take(s: State, message: tuple) -> State:
        net = list(s.net)
        net.remove(message)
        return s._replace(net=tuple(net))

    @staticmethod
    def request(s: State, conn: int, owner: int, channel: str, operation: str, argument: str = "") -> State:
        # A request on a connection the server closed gets UNREGISTERED and is never applied (`_GrpcRpc._known`).
        if conn not in s.server.alive:
            return s
        return Network.put(s, ("q", conn, owner, channel, operation, argument, True))

    @staticmethod
    def abandon(s: State, owner: int, channel: str) -> State:
        """The caller stopped waiting: a cancelled or timed-out gRPC call drops its answer."""
        return Network._unawait(s, lambda m: m[2] == owner and m[3] == channel)

    @staticmethod
    def cut(s: State, conn: int) -> State:
        """The client closed `conn`: every request on it fails at once, and no push reaches the client on it."""
        s = s._replace(net=tuple(m for m in s.net if m[0] == "q" or m[1] != conn))
        return Network._unawait(s, lambda m: m[1] == conn)

    @staticmethod
    def _unawait(s: State, gone: Callable[[tuple], bool]) -> State:
        return s._replace(net=tuple(sorted((*m[:6], False) if m[0] == "q" and gone(m) else m for m in s.net)))

    @staticmethod
    def pending(s: State, owner: int, operation: str) -> bool:
        return any(m[0] == "q" and m[2] == owner and m[4] == operation for m in s.net)

    @staticmethod
    def awaited(s: State) -> bool:
        return any(m[0] == "q" and m[6] for m in s.net)


class Rules:
    """The rules of the server, from the lock module of Nacos 3.3.1, its files cited by name and line."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg

    def _ttl(self) -> int:
        # LockOperationServiceImpl.java:423-428, :487-492: min(maxExpireTime, expiredTime).
        cap = self.cfg.server_max_ttl
        return self.cfg.ttl if cap is None else min(cap, self.cfg.ttl)

    @staticmethod
    def _purge(srv: Server, now: int) -> Server:
        # peekFirstWaiterUnderLock drops expired entries at the head only, AbstractAtomicLock.java:291-300, and
        # WaitEntry.isExpired is now >= waitDeadline, model/WaitEntry.java:84-86.
        queue = srv.queue
        while queue and queue[0][2] <= now:
            queue = queue[1:]
        return srv._replace(queue=queue)

    @staticmethod
    def _auto_expire(srv: Server, now: int) -> Server:
        # AbstractAtomicLock.java:320-334: expiredTimestamp > 0 and now > expiredTimestamp.
        if srv.owner != NONE and now > srv.end:
            return srv._replace(owner=NONE, owner_conn=NONE, end=0)
        return srv

    def _add_waiter(self, srv: Server, now: int, owner: int, conn: int) -> tuple[Server, int]:
        # AbstractAtomicLock.java:157-177: an entry of the same owner and connection keeps its place and gets the new
        # deadline; the position counts expired entries not yet dropped.
        deadline = now + self.cfg.wait_time
        for i, (o, c, _) in enumerate(srv.queue):
            if o == owner and c == conn:
                return srv._replace(queue=_at(srv.queue, i, (o, c, deadline))), i
        return srv._replace(queue=(*srv.queue, (owner, conn, deadline))), len(srv.queue)

    def _notify_head(self, s: State) -> State:
        # notifyFirstWaiter, LockOperationServiceImpl.java:537-554: pushWithoutAck to the connection of the head,
        # which fails silently if that connection is gone.
        srv = self._purge(s.server, s.now)
        s = s._replace(server=srv)
        if srv.queue and srv.queue[0][1] in srv.alive:
            s = Network.put(s, ("n", srv.queue[0][1], srv.queue[0][0], "notify"))
        return s

    def acquire(self, s: State, owner: int, conn: int, kind: str) -> tuple[State, str]:
        """acquireLock, LockOperationServiceImpl.java:212-247, with a NonReentrantAtomicLock (NON_REENTRANT)."""
        srv, now = s.server, s.now
        end = now + self._ttl()
        waits = kind != "try"  # waitTime > 0 for lock(), -1 for try_acquire()
        if kind == "retry":
            # tryLockAsQueueHead, AbstractAtomicLock.java:216-241: only the head entry of this owner and connection
            # may take the lock, which pops it; a retry while the lock is held answers waiting(0) and renews nothing.
            srv = self._purge(srv, now)
            if not srv.queue or srv.queue[0][:2] != (owner, conn):
                return s._replace(server=srv), "refused"
            srv = self._auto_expire(srv, now)
            if srv.owner == NONE:
                srv = srv._replace(owner=owner, owner_conn=conn, end=end, queue=srv.queue[1:])
                return s._replace(server=srv), "granted"
            return s._replace(server=srv), "wait0"
        # Strict FIFO, :221-228: a plain request queues behind live waiters even when the lock is free.
        srv = self._purge(srv, now)
        if srv.queue:
            if not waits:
                return s._replace(server=srv), "refused"
            srv, pos = self._add_waiter(srv, now, owner, conn)
            return s._replace(server=srv), f"wait{pos}"
        # tryLock, AbstractAtomicLock.java:397-408, then NonReentrantAtomicLock.doTryLock, :44-53: free or nothing, the
        # same owner included.
        srv = self._auto_expire(srv, now)
        if srv.owner == NONE:
            return s._replace(server=srv._replace(owner=owner, owner_conn=conn, end=end)), "granted"
        if not waits:
            return s._replace(server=srv), "refused"
        srv, pos = self._add_waiter(srv, now, owner, conn)
        return s._replace(server=srv), f"wait{pos}"

    def release(self, s: State, owner: int) -> tuple[State, str]:
        """releaseLock, LockOperationServiceImpl.java:166-210: owner check only, no expiry check, no connection."""
        srv = s.server
        if srv.owner == NONE and not srv.queue:  # the lock was removed from the map, :168-171
            return s, "fail"
        released = srv.owner == owner  # unLock, AbstractAtomicLock.java:421-434
        if released:
            s = s._replace(server=srv._replace(owner=NONE, owner_conn=NONE, end=0))
        if s.server.owner == NONE:  # :182-205, also after a refused release of a free lock
            s = self._notify_head(s)
        return s, "ok" if released else "fail"

    def renew(self, s: State, owner: int) -> tuple[State, str]:
        """renew, AbstractAtomicLock.java:347-361: owner check only, no expiry check, so an expired lock that the
        scanner has not freed yet is renewed."""
        if s.server.owner != owner:
            return s, "false"
        return s._replace(server=s.server._replace(end=s.now + self._ttl())), "true"

    def cancel_wait(self, s: State, owner: int, conn: int) -> tuple[State, str]:
        """cancelWaitInternal, LockOperationServiceImpl.java:255-278: removing an entry notifies the new head."""
        queue = s.server.queue
        for i, (o, c, _) in enumerate(queue):
            if o == owner and c == conn:
                s = s._replace(server=s.server._replace(queue=queue[:i] + queue[i + 1 :]))
                return self._notify_head(s), "ok"
        return s, "ok"

    def cleanup(self, s: State, conn: int) -> State:
        """cleanupSingleLock, LockOperationServiceImpl.java:375-410, which the disconnection of a connection
        triggers, LockConnectionEventListener.java:53-66."""
        srv = s.server
        held = srv.owner != NONE and srv.owner_conn == conn
        if held:
            srv = srv._replace(owner=NONE, owner_conn=NONE, end=0)
        srv = srv._replace(queue=tuple(e for e in srv.queue if e[1] != conn), pending=srv.pending - {conn})
        s = s._replace(server=srv)
        # Step 3 notifies when the cleanup freed the lock, step 4 when the lock is still held; a free lock whose
        # removed waiter was the notified head notifies nobody.
        if held or srv.owner != NONE:
            s = self._notify_head(s)
        return s

    def expire(self, s: State) -> State:
        """The scanner, schedule/LockExpireScanner.java:66-93, then expireLock, LockOperationServiceImpl.java:306-341."""
        s = s._replace(server=self._auto_expire(s.server, s.now))
        return self._notify_head(s)

    def apply(self, s: State, m: tuple, answer: Callable[[State, int, str, str], State]) -> Iterator[Step]:
        """Apply one request in flight and hand its answer to `answer`; an ACQUIRE may also fail as a Raft write
        that timed out, applied or not, which the handler answers with an error, LockRequestHandler.java:113-115."""
        _, conn, owner, channel, operation, argument, awaited = m
        s = Network.take(s, m)
        if operation in ("RELEASE", "CANCEL_WAIT") and not self.cfg.stale_acquires:
            # An ACQUIRE that has not applied before what its caller sent to undo it is lost.
            stale = [x for x in s.net if x[0] == "q" and x[2] == owner and x[4] == "ACQUIRE" and not x[6]]
            s = s._replace(net=tuple(x for x in s.net if x not in stale))
        outcomes: list[tuple[str, State, str]] = []
        if operation == "ACQUIRE":
            after, result = self.acquire(s, owner, conn, argument)
            outcomes.append(("apply", after, result))
            if s.errors:
                outcomes.append(("error", after._replace(errors=s.errors - 1), "error"))
                outcomes.append(("error", s._replace(errors=s.errors - 1), "error"))
        elif operation == "RELEASE":
            outcomes.append(("apply", *self.release(s, owner)))
        elif operation == "RENEW":
            outcomes.append(("apply", *self.renew(s, owner)))
        else:
            outcomes.append(("apply", *self.cancel_wait(s, owner, conn)))
        for kind, after, result in outcomes:
            what = argument if operation == "ACQUIRE" else ""
            label = f"server applies {operation}{f'({what})' if what else ''} of a{owner} on c{conn}: {result}"
            if not awaited:
                label += " (its caller gave up)"
            elif conn in after.server.alive:
                after = answer(after, owner, channel, result)
            yield kind, label, after


class Client:
    """One process: `Acquisition` and `Locks` (client.py), `Holdings` and `Lease` (lease.py), and its connection."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.n = len(cfg.modes)

    @staticmethod
    def acq(s: State, p: int) -> Acquisition:
        return s.procs[p].acq

    @staticmethod
    def set(s: State, p: int, **changes: Any) -> State:
        proc = s.procs[p]
        return s._replace(procs=_at(s.procs, p, proc._replace(acq=proc.acq._replace(**changes))))

    @staticmethod
    def set_proc(s: State, p: int, **changes: Any) -> State:
        return s._replace(procs=_at(s.procs, p, s.procs[p]._replace(**changes)))

    # The acquisition: `Acquisition.run`, `_ask` and `_leave`, within `Locks._acquire`.

    def session(self, s: State, p: int) -> State:
        """The top of the loop of `Acquisition.run`, `Locks._session`: the current session, else UnavailableError
        after the timeout, or at once when a try_acquire has taken it all; a caller whose `timeout` passed is cancelled
        at this checkpoint."""
        lock, tmo = self.cfg.modes[p] == "lock", self.cfg.lock_timeout
        if lock and tmo is not None and s.now >= tmo:
            return self.finish(s, p, "timeout")
        deadline = s.now + self.cfg.session_timeout if lock else self.cfg.session_timeout
        if s.now >= deadline:
            return self.finish(s, p, "unavailable")
        s = self.set(s, p, pc="session", t=deadline)
        if s.procs[p].conn != NONE:
            s = self.ask(s, p)
        return s

    def ask(self, s: State, p: int) -> State:
        """`Acquisition._ask`: ASKED until the answer; another session than the owner asked on makes it JOINING
        first, and only HEAD sends the retry of the head of the queue. The ask is shielded."""
        a, conn = self.acq(s, p), s.procs[p].conn
        if conn not in s.server.alive:
            # UNREGISTERED: the server did nothing, `Rpc.request` raises UnavailableError as itself and
            # `_GrpcRpc._known` abandons the connection, whose end the acquisition waits for, then for a session.
            return self.disconnected(s, p)
        state = a.state if conn == a.holdings else "joining"
        kind = "try" if self.cfg.modes[p] == "try" else ("retry" if state == "head" else "plain")
        s = self.set(s, p, pc="ask", state=state, holdings=conn, woken=False, sent=s.now, t=self.cut(s.now, p))
        return Network.request(s, conn, a.owner, "ask", "ACQUIRE", kind)

    def cut(self, now: int, p: int) -> int:
        """When an ACQUIRE sent now is cut: by the timeout of its request, or earlier by `Acquisition._until`, the
        time that the caller gave the acquisition."""
        limit = self.cfg.lock_timeout if self.cfg.modes[p] == "lock" else self.cfg.session_timeout
        until = now + self.cfg.request_timeout
        return until if limit is None else max(now, min(until, limit))

    def answered(self, s: State, p: int, result: str) -> State:
        """The state that the answer gives, the end of `Acquisition._ask`, then the rest of the loop of `run`."""
        a = self.acq(s, p)
        if result == "error":
            # A ServerError leaves it ASKED and reaches the caller.
            return self.finish(s, p, "error", asked=True)
        if result == "granted":
            return self.hold(s, p)
        if self.cfg.modes[p] == "try":
            return self.finish(s, p, "refused")
        pos = -1 if result == "refused" else int(result[4:])
        if a.state == "head" and pos < 0:  # the server dropped the owner from the queue, which it joins again
            return self.session(self.set(s, p, state="joining"), p)
        if a.state != "head" and pos == 0:  # the head of the queue retries at once
            return self.session(self.set(s, p, state="head"), p)
        return self.wait(self.set(s, p, state="waiting"), p)

    def wait(self, s: State, p: int) -> State:
        """WAITING: a notification makes it HEAD; after a poll it asks again as it is."""
        if self.acq(s, p).woken:
            return self.session(self.set(s, p, state="head"), p)
        return self.set(s, p, pc="wait", t=s.now + self.cfg.poll)

    def gave_up(self, s: State, p: int) -> State:
        """The `except UnavailableError` of `Acquisition.run` for UnansweredError, an ACQUIRE without an answer in
        time or on a session that ended meanwhile: its outcome is unknown, so undo it, and go on as a new owner, which
        asks only once the old one is undone."""
        s = self.leave(s, p, asked=True)
        s = self.set(s, p, pc="undo", owner=self.acq(s, p).owner + self.n, state="joining")
        return self.proceed(s, p)

    def proceed(self, s: State, p: int) -> State:
        """`Holdings.undone`: the acquisition goes on once the server answered what undoes its last owner, or keeps
        nothing of it anyway, as when the session ended."""
        a = self.acq(s, p)
        if a.pc == "undo" and not any(task[1] == a.owner - self.n for task in s.procs[p].undoing):
            return self.session(s, p)
        return s

    def leave(self, s: State, p: int, *, asked: bool) -> State:
        """`Acquisition._leave`: ASKED undoes the lock and the place in the queue, WAITING and HEAD the place."""
        a = self.acq(s, p)
        if asked:
            s = self.undo(s, p, a.holdings, "RELEASE", a.owner, a.sent + self.cfg.ttl)
        if self.cfg.modes[p] == "lock" and (asked or a.state != "joining"):
            s = self.undo(s, p, a.holdings, "CANCEL_WAIT", a.owner, a.sent + self.cfg.wait_time)
        return s

    def finish(self, s: State, p: int, result: str, *, asked: bool = False) -> State:
        """The `finally` of `Acquisition.run`."""
        s = self.leave(s, p, asked=asked)
        return self.end(s, p, result)

    def end(self, s: State, p: int, result: str) -> State:
        """The acquisition is over: only its last owner and its result still matter, so equal ends are one state."""
        over = Acquisition("done", self.acq(s, p).owner, "joining", NONE, False, 0, 0, NONE, NONE, False, result)
        return self.set_proc(s, p, acq=over)

    # The lease, `Lease`.

    def hold(self, s: State, p: int) -> State:
        """The lease of a grant, then `Lease._keep`: it expires the TTL after its acquisition was sent."""
        expires = self.acq(s, p).sent + self.cfg.ttl
        return self.set(
            s, p, pc="held", expires=expires, renew_at=min(s.now + self.cfg.interval, expires), renewing=False
        )

    def lose(self, s: State, p: int, why: str) -> State:
        """`Lease._lose`: stop renewing; `Lease.release` never releases a lost lease."""
        s = Network.abandon(s, self.acq(s, p).owner, "renew")
        return self.end(s, p, f"lost: {why}")

    def expire(self, s: State, p: int) -> State:
        """`Lease._expire`: lost, and released in the background, as a renewal without an answer may have reached
        the server."""
        return self.lose(self.release_later(s, p), p, "its TTL ran out without renewal")

    def release_later(self, s: State, p: int) -> State:
        """`Lease._release_later`: until the TTL after the last request that may have renewed the lock was sent."""
        a = self.acq(s, p)
        return self.undo(s, p, a.holdings, "RELEASE", a.owner, a.sent + self.cfg.ttl)

    def renew(self, s: State, p: int) -> State:
        """`Lease._renew`."""
        a = self.acq(s, p)
        s = self.set(s, p, renew_at=NONE, renewing=True, sent=s.now)
        return Network.request(s, a.holdings, a.owner, "renew", "RENEW")

    def renewed(self, s: State, p: int, result: str) -> State:
        a = self.acq(s, p)
        if result == "false":
            return self.lose(s, p, "the server says this client no longer holds it")
        expires = a.sent + self.cfg.ttl
        return self.set(s, p, expires=expires, renewing=False, renew_at=min(s.now + self.cfg.interval, expires))

    def renew_failed(self, s: State, p: int) -> State:
        # `Lease._keep`: retried after min(backoff, interval), never past the deadline.
        a = self.acq(s, p)
        s = Network.abandon(s, a.owner, "renew")
        delay = min(self.cfg.backoff, self.cfg.interval)
        return self.set(s, p, renewing=False, renew_at=min(s.now + delay, a.expires))

    def body_ends(self, s: State, p: int) -> State:
        """`hold` leaves normally, and `Lease.release`: released first, then RELEASE."""
        a = self.acq(s, p)
        s = Network.abandon(s, a.owner, "renew")
        s = self.set(s, p, pc="releasing", renewing=False, t=s.now + self.cfg.request_timeout)
        return Network.request(s, a.holdings, a.owner, "release", "RELEASE")

    def body_raises(self, s: State, p: int) -> State:
        """`Lease._abandon`: lost, and released in the background."""
        s = Network.abandon(s, self.acq(s, p).owner, "renew")
        s = self.release_later(s, p)
        return self.end(s, p, "abandoned")

    def released(self, s: State, p: int, result: str) -> State:
        return self.end(s, p, "released" if result == "ok" else "lost before the release")

    def release_failed(self, s: State, p: int) -> State:
        # `Lease.release` without an answer: logged, and released in the background.
        s = Network.abandon(s, self.acq(s, p).owner, "release")
        s = self.release_later(s, p)
        return self.end(s, p, "released in the background")

    # What the session undoes, `Holdings` and the Reconciler of `Locks`: each key with a request of its own, sent
    # again when it gets no answer, until an answer or until the server keeps nothing of the owner anyway. The model
    # has no error answer to them, which the Reconciler retries likewise, and no backoff, whose delays are far below
    # a tick.

    def undo(self, s: State, p: int, conn: int, operation: str, owner: int, deadline: int) -> State:
        """`Holdings.undo`: nothing once the session ended, or once the server keeps nothing of the owner anyway."""
        proc = s.procs[p]
        if conn == NONE or proc.conn != conn or s.now >= deadline:
            return s
        task = (operation, owner, deadline, s.now + self.cfg.request_timeout)
        s = self.set_proc(s, p, undoing=tuple(sorted((*proc.undoing, task))))
        return Network.request(s, conn, owner, f"undo {operation}", operation)

    def undone(self, s: State, p: int, operation: str, owner: int) -> State:
        """An answer settles the key, which the Reconciler forgets, and so does its deadline: `Reconciler._done` and
        `_due`. The acquisition that awaited it may go on."""
        return self.proceed(self.forget(s, p, operation, owner), p)

    def forget(self, s: State, p: int, operation: str, owner: int) -> State:
        s = Network.abandon(s, owner, f"undo {operation}")
        return self.set_proc(s, p, undoing=tuple(t for t in s.procs[p].undoing if t[:2] != (operation, owner)))

    def undo_again(self, s: State, p: int, operation: str, owner: int, deadline: int) -> State:
        """A request of the Reconciler got no answer and is sent again, `Reconciler._unanswered`."""
        return self.undo(self.forget(s, p, operation, owner), p, s.procs[p].conn, operation, owner, deadline)

    # Answers and pushes.

    def answer(self, s: State, owner: int, channel: str, result: str) -> State:
        p = owner % self.n
        if channel == "ask":
            return self.answered(s, p, result)
        if channel == "renew":
            return self.renewed(s, p, result)
        if channel == "release":
            return self.released(s, p, result)
        return self.undone(s, p, channel.removeprefix("undo "), owner)

    def notified(self, s: State, p: int, owner: int) -> State:
        """`Locks.notified`: only an owner that asked on the session and has not left has an event to set."""
        a = self.acq(s, p)
        if a.owner != owner or a.pc not in ("ask", "wait"):
            return s
        s = self.set(s, p, woken=True)
        return self.wait(s, p) if a.pc == "wait" else s

    # Connections, `each_session` and `Locks._serve_session`.

    def disconnected(self, s: State, p: int) -> State:
        """The session closed on the client: requests on it fail at once, and `Holdings.end` loses its leases,
        wakes its waiters and drops what it was undoing."""
        s = Network.cut(s, s.procs[p].conn)
        s = self.set_proc(s, p, conn=NONE, undoing=())
        a = self.acq(s, p)
        if a.pc == "ask":
            return self.gave_up(s, p)
        if a.pc == "undo":
            return self.proceed(s, p)
        if a.pc == "wait":
            return self.session(self.set(s, p, state="head"), p)
        if a.pc == "held":
            return self.lose(s, p, "the connection closed")
        if a.pc == "releasing":
            return self.end(s, p, "released in the background")
        return s

    def connected(self, s: State, p: int) -> State:
        conn = s.conns
        s = s._replace(conns=conn + 1, server=s.server._replace(alive=s.server.alive | {conn}))
        s = self.set_proc(s, p, conn=conn)
        if self.acq(s, p).pc == "session":
            s = self.ask(s, p)
        return s

    def close(self, s: State, p: int) -> State:
        """`Locks.__aexit__`: the holdings end, which loses the leases and undoes nothing more, the acquisitions
        are cancelled, then the connection closes."""
        a = self.acq(s, p)
        if a.pc == "held":
            s = self.lose(s, p, "the client closed")
        elif a.pc in ("session", "ask", "undo", "wait"):
            s = self.end(s, p, "unavailable")
        elif a.pc == "releasing":
            s = self.end(s, p, "released in the background")
        s = self.disconnected(s, p)
        return self.set_proc(s, p, closed=True)

    def due(self, s: State, p: int) -> Iterator[tuple[str, State]]:
        """The timers due now; time does not advance while one is."""
        proc, a, now, tmo = s.procs[p], s.procs[p].acq, s.now, self.cfg.lock_timeout
        o = a.owner
        if a.pc in ("session", "undo", "wait") and self.cfg.modes[p] == "lock" and tmo is not None and now >= tmo:
            yield f"a{o} times out: TimeoutError", self.finish(s, p, "timeout")
        if a.pc == "session" and now >= a.t:
            yield f"a{o} finds no session: UnavailableError", self.finish(s, p, "unavailable")
        if a.pc == "undo" and self.cfg.modes[p] == "try" and now >= self.cfg.session_timeout:
            yield f"a{o} is out of time: UnavailableError", self.finish(s, p, "unavailable")
        if a.pc == "ask" and now >= a.t:
            yield f"a{o}'s ACQUIRE gets no answer on c{a.holdings}", self.gave_up(Network.abandon(s, o, "ask"), p)
        if a.pc == "wait" and now >= a.t:
            yield f"a{o} polls again", self.session(s, p)
        if a.pc == "held":
            if now >= a.expires:
                yield f"a{o}'s lease expires on the client", self.expire(s, p)
            elif a.renew_at != NONE and now >= a.renew_at:
                yield f"a{o} renews", self.renew(s, p)
            elif a.renewing and now >= a.sent + self.cfg.request_timeout:
                yield f"a{o}'s RENEW times out", self.renew_failed(s, p)
        if a.pc == "releasing" and now >= a.t:
            yield f"a{o}'s RELEASE times out", self.release_failed(s, p)
        for operation, owner, deadline, until in proc.undoing:
            # The request on its way ends first, `Reconciler._due`.
            if now >= max(deadline, until):
                yield f"p{p} gives up the {operation} of a{owner}", self.undone(s, p, operation, owner)
            elif now >= until:
                after = self.undo_again(s, p, operation, owner, deadline)
                yield f"p{p}'s background {operation} of a{owner} times out and is sent again", after


class Model:
    """The processes, the server and the network, and the steps between their states."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.server = Rules(cfg)
        self.client = Client(cfg)

    def initial(self) -> State:
        n = len(self.cfg.modes)
        s = State(
            now=0,
            server=Server(NONE, NONE, 0, (), frozenset(range(n)), frozenset(), frozenset()),
            procs=tuple(
                Process(p, False, (), Acquisition("session", p, "joining", NONE, False, 0, 0, NONE, NONE, False, ""))
                for p in range(n)
            ),
            net=(),
            drops=self.cfg.drops,
            errors=self.cfg.errors,
            closes=self.cfg.closes,
            conns=n,
            late=self.cfg.late,
        )
        for p in range(n):
            s = self.client.session(s, p)
        return s

    def settle(self, kind: str, label: str, s: State) -> Iterator[Step]:
        """Deliver or lose each notification that the step pushed."""
        pushed = next((m for m in s.net if m[0] == "n"), None)
        if pushed is None:
            yield kind, label, s
            return
        s = Network.take(s, pushed)
        _, conn, owner, _ = pushed
        p = owner % len(s.procs)
        if s.procs[p].conn != conn:  # the client left that connection: the push goes nowhere
            yield from self.settle(kind, f"{label}, the notification of a{owner} is lost", s)
            return
        yield from self.settle(kind, f"{label}, notifies a{owner}", self.client.notified(s, p, owner))
        if self.cfg.lose_notifications:  # pushWithoutAck, LockOperationServiceImpl.java:545-552
            yield from self.settle("lose", f"{label}, the notification of a{owner} is lost", s)

    def steps(self, s: State, horizon: int) -> list[Step]:
        out: list[Step] = []
        for kind, label, after in self._steps(s, horizon):
            out.extend(self.settle(kind, label, after))
        return out

    def _steps(self, s: State, horizon: int) -> Iterator[Step]:
        client, srv = self.client, s.server
        if all(proc.acq.pc == "done" for proc in s.procs):
            return
        urgent = False
        for p in range(len(s.procs)):
            for label, after in client.due(s, p):
                urgent = True
                yield "due", label, after
        # The server notices a connection that its client closed, cleans up a closed connection and runs its scanner
        # within a second, LockExpireScanner.java:57, so before time moves on.
        for conn in sorted(srv.alive):
            owned = any(proc.conn == conn for proc in s.procs)
            if not owned:
                urgent = True
                yield "follow", f"the server finds c{conn} closed", self.close_on_server(s, conn)
            elif s.drops:
                yield (
                    "drop",
                    f"the server closes c{conn} first",
                    self.close_on_server(s._replace(drops=s.drops - 1), conn),
                )
        for conn in sorted(srv.pending):
            urgent = True
            yield "cleanup", f"the server cleans up c{conn}", self.server.cleanup(s, conn)
        if srv.owner != NONE and s.now > srv.end:
            urgent = True
            yield "expire", f"the server expires a{srv.owner}'s lock", self.server.expire(s)
        for m in sorted(set(s.net)):
            yield from self.server.apply(s, m, client.answer)
        for p, proc in enumerate(s.procs):
            owner = proc.acq.owner
            if proc.acq.pc == "held":
                yield "body", f"a{owner}'s block ends", client.body_ends(s, p)
                if self.cfg.raises:
                    yield "raise", f"a{owner}'s block raises", client.body_raises(s, p)
            if proc.acq.pc == "done" and not proc.undoing:
                # Nothing of an idle process acts on the lock any more, except its connection, which the server closes.
                if proc.conn in srv.alive and s.drops:
                    after = client.disconnected(s._replace(drops=s.drops - 1), p)
                    yield "drop", f"p{p} closes c{proc.conn}", after
                continue
            if proc.conn != NONE:
                if proc.conn in srv.closed:
                    yield "follow", f"p{p} finds c{proc.conn} closed", client.disconnected(s, p)
                elif s.drops:
                    after = client.disconnected(s._replace(drops=s.drops - 1), p)
                    yield "drop", f"p{p} closes c{proc.conn} first, as after a failed health check", after
            elif not proc.closed:
                yield "connect", f"p{p} connects c{s.conns}", client.connected(s, p)
            if s.closes and not proc.closed:
                yield "close", f"p{p}'s LockClient closes", client.close(s._replace(closes=s.closes - 1), p)
        if not urgent and s.now < horizon:
            # A request whose caller gave up applies within the tick or never, which bounds the states; one whose
            # caller still waits makes it time out in the next tick, as often as the late budget allows.
            later = s._replace(now=s.now + 1, net=tuple(m for m in s.net if m[6]))
            if not Network.awaited(s):
                yield "tick", f"t={s.now + 1}", later
            elif s.late:
                yield "late", f"t={s.now + 1}, answers still on the way", later._replace(late=s.late - 1)

    def close_on_server(self, s: State, conn: int) -> State:
        srv = s.server
        s = s._replace(
            server=srv._replace(alive=srv.alive - {conn}, closed=srv.closed | {conn}, pending=srv.pending | {conn})
        )
        # A request the server accepted before closing may still apply, after the cleanup too, when late_apply.
        return s._replace(net=tuple(m for m in s.net if m[1] != conn or self.cfg.late_apply))


# The checks.


def mutual_exclusion(model: Model, s: State) -> str | None:
    """Two leases held at once, unless one of them is on a connection the server closed and its client has not
    noticed yet: the documented caveat that a holder cut off from the server cannot know it lost the lock."""
    held = [proc.acq for proc in s.procs if proc.acq.pc == "held"]
    if len(held) < 2:
        return None
    if all(a.holdings in s.server.alive for a in held):
        return f"a{held[0].owner} and a{held[1].owner} both hold the lock, server owner a{s.server.owner}"
    return None


def cut_off_overlap(model: Model, s: State) -> str | None:
    held = [proc.acq for proc in s.procs if proc.acq.pc == "held"]
    if len(held) >= 2 and mutual_exclusion(model, s) is None:
        return f"a{held[0].owner} and a{held[1].owner} both hold the lock; one is on a connection the server closed"
    return None


def stale_belief(model: Model, s: State) -> str | None:
    """A lease that the client holds on a live connection while the server gives the lock to nobody or another."""
    for proc in s.procs:
        a = proc.acq
        if a.pc == "held" and a.holdings in s.server.alive and s.server.owner != a.owner and s.now < a.expires:
            return f"a{a.owner} holds a lease until t={a.expires} on live c{a.holdings}, server owner a{s.server.owner}"
    return None


def _undoing(s: State, owner: int, operation: str) -> bool:
    """Whether a request that takes back the lock or the place of `owner` is on its way or will be sent again."""
    tasks = s.procs[owner % len(s.procs)].undoing
    return any(task[:2] == (operation, owner) for task in tasks) or Network.pending(s, owner, operation)


def piled_up(model: Model, s: State) -> str | None:
    """A process that undoes more than one owner at once, the lock and the place of each: the new owner of an
    acquisition asked before the last one was undone, so that the requests of the acquisition add up for as long
    as no answer comes."""
    for p, proc in enumerate(s.procs):
        if len({owner for _, owner, _, _ in proc.undoing}) > 1 or len(proc.undoing) > 2:
            return f"p{p} undoes {len(proc.undoing)} at once: {[task[:2] for task in proc.undoing]}"
    return None


def abandoned_waiter(model: Model, s: State) -> str | None:
    """A live queue entry of an owner that no acquisition asks as any more, on a connection that stays open, that
    nothing removes. One that lasts no longer than a request does not count: its CANCEL_WAIT was sent until the
    wait time had passed since its ACQUIRE was sent, which the server applied up to a request later."""
    for owner, conn, deadline in s.server.queue:
        proc = s.procs[owner % len(s.procs)]
        a = proc.acq
        if (
            deadline > s.now + model.cfg.request_timeout
            and not (a.owner == owner and a.pc in ("session", "ask", "wait"))
            and conn in s.server.alive
            and proc.conn == conn
            and not _undoing(s, owner, "CANCEL_WAIT")
        ):
            return f"a{owner} stays queued on c{conn} until t={deadline}; its acquisition is {a.pc} {a.result}".rstrip()
    return None


def orphan_grant(model: Model, s: State) -> str | None:
    """The server holds the lock for an owner that holds no lease, on a connection that stays open, with no RELEASE
    coming: others wait for the server's TTL. One that lasts no longer than a request does not count: its RELEASE
    was sent until the TTL had passed since the last ACQUIRE or RENEW was sent, which the server applied up to a
    request later."""
    srv = s.server
    if srv.owner == NONE or srv.owner_conn not in srv.alive or srv.end <= s.now + model.cfg.request_timeout:
        return None
    proc = s.procs[srv.owner % len(s.procs)]
    a = proc.acq
    if proc.conn != srv.owner_conn or (a.owner == srv.owner and a.pc in ("held", "releasing")):
        return None
    if _undoing(s, srv.owner, "RELEASE"):
        return None
    return f"the server holds a{srv.owner}'s lock until t={srv.end}; its acquisition is {a.pc} {a.result}".rstrip()


def grant_after_cleanup(model: Model, s: State) -> str | None:
    """The server holds the lock for a connection it has already cleaned up, which only the TTL frees: an ACQUIRE
    accepted before the disconnection applied after its CLEANUP_CONNECTION (a race of the server)."""
    srv = s.server
    if srv.owner != NONE and srv.owner_conn in srv.closed and srv.owner_conn not in srv.pending and s.now <= srv.end:
        return f"the server holds a{srv.owner}'s lock for cleaned-up c{srv.owner_conn} until t={srv.end}"
    return None


CHECKS: dict[str, Callable[[Model, State], str | None]] = {
    "mutual exclusion": mutual_exclusion,
    "cut-off overlap": cut_off_overlap,
    "stale belief": stale_belief,
    "abandoned waiter": abandoned_waiter,
    "orphan grant": orphan_grant,
    "grant after cleanup": grant_after_cleanup,
    "undo pile-up": piled_up,
}


@dataclass
class Result:
    states: int = 0
    transitions: int = 0
    seconds: float = 0.0
    undoing: int = 0  # the most that one process undid at once
    traces: dict[str, list[str]] = field(default_factory=dict)  # the shortest trace of each check that failed
    kinds: dict[str, list[str]] = field(default_factory=dict)  # the shortest of each kind of failure, for reports
    stuck: list[str] | None = None  # a fair continuation that does not end every acquisition

    def found(self, check: str) -> bool:
        return check in self.traces


def _trace(parents: dict[State, tuple[State | None, str]], s: State) -> list[str]:
    labels = []
    while True:
        parent, label = parents[s]
        if parent is None:
            break
        labels.append(label)
        s = parent
    return labels[::-1]


# A fair continuation: no more drops, errors, lost notifications or raising blocks; every message is handled, every
# closed connection noticed and cleaned up, every block ends, and time passes only when nothing else can happen.
_FAIR = ("due", "follow", "cleanup", "expire", "apply", "connect", "body", "tick")


def _continue_fairly(model: Model, s: State, good: set[State], limit: int = 400) -> list[str] | None:
    path: list[State] = []
    labels: list[str] = []
    for _ in range(limit):
        if s in good or all(proc.acq.pc == "done" for proc in s.procs):
            good.update(path)
            return None
        path.append(s)
        steps = model.steps(s, horizon=1 << 30)
        step = min((st for st in steps if st[0] in _FAIR), key=lambda st: _FAIR.index(st[0]), default=None)
        if step is None:
            break
        labels.append(step[1])
        s = step[2]
    return labels[-40:]


def explore(cfg: Config, *, liveness: bool = True) -> Result:
    model = Model(cfg)
    start = time.perf_counter()
    first = model.initial()
    parents: dict[State, tuple[State | None, str]] = {first: (None, "")}
    queue = deque([first])
    result = Result()
    good: set[State] = set()
    while queue:
        s = queue.popleft()
        result.undoing = max(result.undoing, *(len(proc.undoing) for proc in s.procs))
        for name, check in CHECKS.items():
            if (why := check(model, s)) is not None:
                kind = f"{name}: {re.sub(r'[0-9]+', '#', why)}"
                if kind not in result.kinds:
                    result.kinds[kind] = [*_trace(parents, s), f"VIOLATION: {why}"]
                    result.traces.setdefault(name, result.kinds[kind])
        steps = model.steps(s, cfg.horizon)
        result.transitions += len(steps)
        if liveness and result.stuck is None and s.now == cfg.horizon:
            stuck = _continue_fairly(model, s, good)
            if stuck is not None:
                result.stuck = [*_trace(parents, s), "--- then, continuing fairly:", *stuck]
        for _, label, after in steps:
            if after not in parents:
                parents[after] = (s, f"[t={s.now}] {label}")
                queue.append(after)
    result.states = len(parents)
    result.seconds = time.perf_counter() - start
    return result


# The configurations, each with the checks that fail in it. Mutual exclusion, apart from the cut-off caveat, and the
# end of every acquisition must hold in all of them; the other checks document the holes that remain, which the
# report of each run prints as shortest traces (pytest -s):
#
# - cut-off overlap: a holder cut off from the server cannot know that it lost the lock, as `Lease` documents.
# - grant after cleanup: a race of the server, which applies an ACQUIRE after the cleanup of its connection.
# - orphan grant and abandoned waiter: only with `stale_acquires`, when the server applies an ACQUIRE whose caller
#   gave up after it answered the RELEASE or the CANCEL_WAIT sent to undo it: the client sends each of them until its
#   first answer, and nothing after. The lock then stays granted to an owner that nobody asks as, until its TTL runs
#   out counted from when the server applied the ACQUIRE, or the place in the queue stays taken until its wait time
#   does; meanwhile the acquisition that gave the owner up waits behind it as a new owner, as every other one does.
#   `Acquisition` documents it. No other case leaves a lock or a place to nobody on a connection that stays open.
#
# No configuration may show an undo pile-up: an acquisition has its ACQUIRE on its way, or the RELEASE and the
# CANCEL_WAIT that undo its last owner, never both and never those of two owners. The price is the time that a new
# owner waits while the session answers nothing: until the TTL has passed since the ACQUIRE was sent, and the wait
# time, instead of one backoff.

_RESIDUAL = {"abandoned waiter", "orphan grant"}

CASES: dict[str, tuple[Config, set[str]]] = {
    # Connections close on either side first, the server cleans up later, requests in flight are applied or lost.
    # Blocks that raise are left to the other configurations, which keeps this one within a few seconds.
    "connection loss": (Config(horizon=6, drops=1, late=0, raises=False), {"cut-off overlap", "grant after cleanup"}),
    # Answers arrive after the request timeout, and the server applies requests whose caller gave up, also after
    # what undoes them, which leaves the residual.
    "slow answers": (Config(horizon=7, drops=0, late=1), _RESIDUAL),
    "slow answers, none applied after its undoing": (Config(horizon=7, drops=0, late=1, stale_acquires=False), set()),
    "try_acquire, connection loss": (
        Config(modes=("lock", "try"), horizon=5, drops=1, late=0, raises=False),
        {"cut-off overlap", "grant after cleanup"},
    ),
    "try_acquire, slow answers": (Config(modes=("lock", "try"), horizon=6, drops=0, late=1), _RESIDUAL),
    "try_acquire, slow answers, none applied after its undoing": (
        Config(modes=("lock", "try"), horizon=6, drops=0, late=1, stale_acquires=False),
        set(),
    ),
    "lock timeout and client close": (
        Config(horizon=6, drops=0, late=0, closes=1, lock_timeout=3),
        {"grant after cleanup"},
    ),
    # The server answers one ACQUIRE with an error, as for a Raft write that timed out, after applying it or not.
    "ACQUIRE answered with an error": (Config(horizon=5, drops=0, late=0, errors=1), set()),
}

EXHAUSTIVE_CASES: dict[str, Config] = {
    "two connection losses": Config(horizon=7, drops=2, late=0),
    "connection loss and slow answers": Config(horizon=5, drops=1, late=1, raises=False),
    "three waiters": Config(modes=("lock", "lock", "lock"), horizon=4, drops=1, late=0, raises=False),
    # An error, a timeout and a close, with a connection loss or with slow answers: with both, 3 ticks did not
    # finish within three minutes.
    "everything and a connection loss": Config(horizon=6, drops=1, late=0, errors=1, closes=1, lock_timeout=3),
    "everything and slow answers": Config(horizon=6, drops=0, late=1, errors=1, closes=1, lock_timeout=3),
}


def _report(name: str, result: Result) -> None:
    print(f"\n{name}: {result.states} states, {result.transitions} transitions, {result.seconds:.1f} s")
    for kind, trace in result.kinds.items():
        print(f"  {kind}", *trace, sep="\n    ")
    if result.stuck:
        print("  stuck:", *result.stuck, sep="\n    ")


def _check(name: str, cfg: Config) -> Result:
    result = explore(cfg)
    _report(name, result)
    assert "mutual exclusion" not in result.traces, result.traces["mutual exclusion"]
    assert "stale belief" not in result.traces, result.traces["stale belief"]
    assert "undo pile-up" not in result.traces, result.traces["undo pile-up"]
    assert result.stuck is None, result.stuck
    return result


@pytest.mark.parametrize("name", CASES)
def test_lock_protocol(name: str) -> None:
    cfg, failing = CASES[name]
    result = _check(name, cfg)
    assert set(result.traces) == failing


@pytest.mark.skipif(not EXHAUSTIVE, reason="set ASYNCNACOS_MODEL_EXHAUSTIVE=1 to run the larger configurations")
@pytest.mark.parametrize("name", EXHAUSTIVE_CASES)
def test_lock_protocol_exhaustively(name: str) -> None:
    result = _check(name, EXHAUSTIVE_CASES[name])
    assert set(result.traces) <= {"cut-off overlap", "grant after cleanup"} | _RESIDUAL


def test_a_session_that_never_answers_has_one_owner_undone_at_a_time() -> None:
    # One process whose requests get no answer for the whole run, on a connection that stays open: every ACQUIRE
    # times out, and so does what undoes its owner. A client that asks again as a new owner after each timeout, as
    # this one did before, has the RELEASE and the CANCEL_WAIT of 3 owners on their way at once from the fourth
    # tick on, 6 requests sent again every tick, and more the longer the TTL is against the timeout of a request:
    # its model had 701927 states within 5 ticks where this one has 7898.
    cfg = Config(modes=("lock",), horizon=8, drops=0, late=8, raises=False, lose_notifications=False)
    result = _check("a session that never answers", cfg)
    assert (result.undoing, set(result.traces) - _RESIDUAL) == (2, set())


def test_a_server_ttl_cap_below_the_renewal_interval_breaks_mutual_exclusion() -> None:
    # nacos.lock.max_expire_time lowers the TTL on the server alone: here 1 tick against a renewal every 2.
    cfg = Config(ttl=6, server_max_ttl=1, horizon=5, drops=0, late=0, lose_notifications=False, raises=False)
    result = explore(cfg)
    _report("server TTL cap", result)
    assert {"mutual exclusion", "stale belief"} <= set(result.traces)
    # A cap of at least the renewal interval keeps the lock between renewals.
    assert "mutual exclusion" not in explore(replace(cfg, server_max_ttl=2)).traces
