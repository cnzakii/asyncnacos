"""An explicit-state model check of the lock protocol: the clients of `asyncnacos.lock` against a Nacos 3.3 server.

The model is written from the code, not imported from it: `Rules` follows the lock module of Nacos 3.3.1, cited as
`File.java:line` under alibaba/nacos@3.3.1:lock/src/main/java/com/alibaba/nacos/lock, and `Client` follows
`src/asyncnacos/lock/client.py` and `lease.py`, cited as `client.py:line` and `lease.py:line`. A change of either side
needs the same change here.

Scope: one key; one acquisition per client process (`LockClient.lock` or `try_lock`), with its lease, its renewals,
its release and the background cleanups of its session; one connection per process at a time, reconnecting after a
loss; the server's queue, notifications, expiry and connection cleanup. Time advances in integer ticks, scaled so that
the request timeout, the session timeout, the poll and the backoff take 1 tick, the renewal interval 1 tick for the
TTL of 3 ticks (the ratios of the defaults: 3 s, 3 s, 5 s, 10 s, 30 s), and a waiter's wait time 3 polls.

Nondeterminism: the server applies the requests in flight in any order, as gRPC unary calls on one connection
complete in any order; an answer reaches its caller in the step that applies the request, or never when the caller
timed out first, and a caller may wait through one tick per `late` budget so that it times out, after which the
server may still apply its request within that tick; notifications are delivered or lost; a connection closes on the
server first, dropping what is in flight to the client, or on the client first, as after a failed health check;
requests accepted before a close may still apply after the server's cleanup (`late_apply`); blocks end normally or by
an exception at any time; a client may close; the server may answer an ACQUIRE with an error after applying it or not.

Urgency: a client timer fires at its deadline before time moves on (a responsive event loop; a body that blocks the
loop is the documented "cancelled only at an await" caveat), and so do the server's scanner, its cleanup of a closed
connection and its noticing a connection that its client closed, which take well under a tick. A client may take any
number of ticks to notice that the server closed its connection, and to reconnect.

The exploration is a breadth-first search, so every trace is a shortest one; `pytest -s` prints them. Liveness is
checked as "every acquisition ends in a fair continuation": from every state at the horizon, the network recovers
(no more losses, errors or lost notifications, every request answered in time, every block ends) and every
acquisition must end within a bounded number of steps. Set ASYNCNACOS_MODEL_EXHAUSTIVE=1 to also run the larger
configurations, which take minutes.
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
    """One configuration of the model; the variants switch the parallel fixes or a suggested one on."""

    modes: tuple[str, ...] = ("lock", "lock")  # one acquisition per process: LockClient.lock or try_lock
    ttl: int = 3
    renew_every: int = 2  # lease.py:213, min(ttl / 3, renew_every), 10 s scaled
    poll: int = 1
    queued_polls: int = 3  # client.py:39
    request_timeout: int = 1
    session_timeout: int = 1
    backoff: int = 0  # the first delays of Backoff, 0.1 s and up, are far below a tick
    lock_timeout: int | None = None  # LockClient.lock(timeout=...), client.py:116
    horizon: int = 6
    drops: int = 1  # connection losses, each closing one connection on the server or on the client first
    errors: int = 0  # error answers to an ACQUIRE, as a Raft write that timed out, applied or not
    late: int = 1  # ticks that may pass while a caller waits for an answer, so that it times out
    closes: int = 0  # LockClient closes while acquisitions run
    lose_notifications: bool = True
    raises: bool = True  # blocks may end by an exception, which leaves the release to the background
    late_apply: bool = True  # a request accepted before its connection closed may apply after the cleanup
    server_max_ttl: int | None = None  # nacos.lock.max_expire_time below the TTL a client asks for
    cancel_after_error: bool = False  # fix (4): a poll that raises still leaves the queue
    release_unknown_grant: bool = False  # suggested: an ACQUIRE without an answer is undone with a RELEASE

    @property
    def interval(self) -> int:
        return max(1, min(self.ttl // 3, self.renew_every))

    @property
    def wait_time(self) -> int:
        return self.poll * self.queued_polls


class Server(NamedTuple):
    """The lock on the server, `AbstractAtomicLock.java` and `MutexAtomicLock.java`, and the connections it knows."""

    owner: int  # the acquisition (owner) holding it, or NONE
    owner_conn: int
    end: int  # expiredTimestamp
    queue: tuple[tuple[int, int, int], ...]  # WaitEntry(owner, connectionId, waitDeadline), in order
    alive: frozenset[int]  # registered connections
    closed: frozenset[int]  # connections the server closed, whose requests it answers with UNREGISTERED
    pending: frozenset[int]  # closed connections whose CLEANUP_CONNECTION has not applied yet


class Acquisition(NamedTuple):
    """The task running `Locks.lock` or `Locks.try_lock`, then the lease and its block."""

    pc: str  # session, ask, wait, held, releasing, done
    head: bool  # client.py:206
    holdings: int  # the session of the last ask, client.py:204
    failed: int  # the session that failed, which `_session` skips, client.py:205 (and `_try`'s holdings)
    queued: int  # the session the waiter is queued on, `_Waiter.queued`
    woken: bool  # `_Waiter.woken`
    t: int  # the deadline of the current wait: session, request, poll or release
    sent: int  # when the ask or the renewal on the way was sent
    expires: int  # Lease._expires; kept after the end for the checks
    renew_at: int  # when `_keep` renews next, or NONE while a renewal is on the way
    renewing: bool
    result: str


class Process(NamedTuple):
    """One LockClient: its connection, the cleanups of its `Holdings` and its acquisition."""

    conn: int  # the session that `_follow` serves, or NONE while reconnecting
    closed: bool
    cleanups: tuple[tuple[str, int], ...]  # Holdings._send: (operation, deadline)
    flying: tuple[str, int, str, int] | None  # the cleanup `_clean` works on: (operation, deadline, phase, until)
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
        # A request on a connection the server closed gets UNREGISTERED and is never applied (grpc/client.py:176).
        if conn not in s.server.alive:
            return s
        return Network.put(s, ("q", conn, owner, channel, operation, argument, True))

    @staticmethod
    def abandon(s: State, owner: int, channel: str) -> State:
        """The caller stopped waiting: a cancelled or timed-out gRPC call drops its answer, connection.py:314."""
        net = []
        for m in s.net:
            if m[0] == "q" and m[2] == owner and m[3] == channel:
                m = (*m[:6], False)
            net.append(m)
        return s._replace(net=tuple(sorted(net)))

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
        """acquireLock, LockOperationServiceImpl.java:212-247, with a MutexAtomicLock (NACOS_LOCK)."""
        srv, now = s.server, s.now
        end = now + self._ttl()
        waits = kind != "try"  # waitTime > 0 for lock(), -1 for try_lock()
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
        # tryLock, AbstractAtomicLock.java:397-408, then MutexAtomicLock.doTryLock, :96-105: free or nothing, the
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
    """One process: `Locks` (client.py), `Holdings` and `Lease` (lease.py), and the connection it follows."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg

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

    # The acquisition, client.py:184-230 (`_wait`, `_queue`) and :175-182 (`_try`).

    def loop(self, s: State, p: int) -> State:
        """The top of the loop of `_queue`, client.py:207-209: a fresh event, then a session."""
        if self.cfg.modes[p] == "lock":
            s = self.set(s, p, woken=False)
        return self.session(s, p)

    def session(self, s: State, p: int) -> State:
        """`_session`, client.py:155-162: a session other than the failed one, or UnavailableError after a timeout."""
        s = self.set(s, p, pc="session", t=s.now + self.cfg.session_timeout)
        conn = s.procs[p].conn
        if conn != NONE and conn != self.acq(s, p).failed:
            s = self.ask(s, p)
        return s

    def ask(self, s: State, p: int) -> State:
        """client.py:211-216: the retry goes only to the queue the waiter joined; the ask is shielded, :168."""
        a, conn = self.acq(s, p), s.procs[p].conn
        head = a.head and conn == a.holdings
        kind = "try" if self.cfg.modes[p] == "try" else ("retry" if head else "plain")
        s = self.set(
            s, p, pc="ask", head=head, holdings=conn, queued=NONE, sent=s.now, t=s.now + self.cfg.request_timeout
        )
        return Network.request(s, conn, p, "ask", "ACQUIRE", kind)

    def answered(self, s: State, p: int, result: str) -> State:
        """What `_queue` or `_try` does with the answer to its ask, client.py:217-230 and :180-182."""
        a, try_ = self.acq(s, p), self.cfg.modes[p] == "try"
        if result == "error":
            # `_ask` catches UnavailableError only, so the ServerError leaves `_queue`, and `_wait` leaves the queue
            # only if `queued` is set, which the ask cleared, :212 (fix (4) sets it).
            if self.cfg.cancel_after_error and not try_:
                s = self.set(s, p, queued=a.holdings)
            s = self.undo_unknown(s, p)
            return self.finish(s, p, "error")
        if result == "granted":
            return self.hold(s, p)
        if try_:
            return self.finish(s, p, "refused")
        pos = -1 if result == "refused" else int(result[4:])
        s = self.set(s, p, queued=a.holdings if pos >= 0 else NONE)
        if a.head != (pos == 0):  # :225-227: the head retries at once; a refused retry joins again at once
            s = self.set(s, p, head=not a.head)
            return self.loop(s, p)
        return self.wait(s, p)

    def wait(self, s: State, p: int) -> State:
        """client.py:228-230: a notification or a poll, then `head` says which."""
        if self.acq(s, p).woken:
            return self.loop(self.set(s, p, head=True), p)
        return self.set(s, p, pc="wait", t=s.now + self.cfg.poll)

    def gave_up(self, s: State, p: int) -> State:
        """`_ask` returns None on UnavailableError, also on a request timeout of a session still open, :170-171."""
        s = self.undo_unknown(s, p)
        s = self.set(s, p, failed=self.acq(s, p).holdings)
        return self.loop(s, p)

    def undo_unknown(self, s: State, p: int) -> State:
        # The suggested fix: an ACQUIRE whose outcome is unknown may have been granted or queued, so undo both.
        a = self.acq(s, p)
        if self.cfg.release_unknown_grant and s.procs[p].conn == a.holdings:
            s = self.clean_up(s, p, a.holdings, "RELEASE", s.now + self.cfg.ttl)
            if self.cfg.modes[p] == "lock":
                s = self.clean_up(s, p, a.holdings, "CANCEL_WAIT", s.now + self.cfg.wait_time)
        return s

    def finish(self, s: State, p: int, result: str) -> State:
        """The `finally` of `_wait`, client.py:192-198: leave the queue in the background if queued."""
        a = self.acq(s, p)
        if self.cfg.modes[p] == "lock" and a.queued != NONE:
            s = self.clean_up(s, p, a.queued, "CANCEL_WAIT", s.now + self.cfg.wait_time)
        return self.set(s, p, pc="done", result=result)

    # The lease, lease.py:132-284.

    def hold(self, s: State, p: int) -> State:
        """`_lease`, client.py:232-233, then `_keep`, lease.py:213-222: expires = sent + TTL on the client clock."""
        expires = self.acq(s, p).sent + self.cfg.ttl
        return self.set(
            s, p, pc="held", expires=expires, renew_at=min(s.now + self.cfg.interval, expires), renewing=False
        )

    def lose(self, s: State, p: int, why: str) -> State:
        """`_lose`, lease.py:247-264: stop renewing; a lost lease is never released, :174-192."""
        s = Network.abandon(s, p, "renew")
        return self.set(s, p, pc="done", result=f"lost: {why}", renewing=False)

    def renew(self, s: State, p: int) -> State:
        """lease.py:222-228 and `_renew`, :237-245."""
        a = self.acq(s, p)
        if s.now >= a.expires:
            return self.lose(s, p, "no renewal within the TTL")
        s = self.set(s, p, renew_at=NONE, renewing=True, sent=s.now)
        return Network.request(s, s.procs[p].conn, p, "renew", "RENEW")

    def renewed(self, s: State, p: int, result: str) -> State:
        a = self.acq(s, p)
        if result == "false":
            return self.lose(s, p, "the server says this client no longer holds it")
        expires = a.sent + self.cfg.ttl
        return self.set(s, p, expires=expires, renewing=False, renew_at=min(s.now + self.cfg.interval, expires))

    def renew_failed(self, s: State, p: int) -> State:
        # lease.py:229-231: retried after min(backoff, interval), never past the deadline, :222.
        s = Network.abandon(s, p, "renew")
        a = self.acq(s, p)
        delay = min(self.cfg.backoff, self.cfg.interval)
        return self.set(s, p, renewing=False, renew_at=min(s.now + delay, a.expires))

    def body_ends(self, s: State, p: int) -> State:
        """`hold` leaves normally, lease.py:284, and `release`, :174-203: released first, then RELEASE."""
        s = Network.abandon(s, p, "renew")
        s = self.set(s, p, pc="releasing", renewing=False, t=s.now + self.cfg.request_timeout)
        return Network.request(s, s.procs[p].conn, p, "release", "RELEASE")

    def body_raises(self, s: State, p: int) -> State:
        """`_abandon`, lease.py:252-257: lost, and the RELEASE goes to the background until the lease would expire."""
        s = Network.abandon(s, p, "renew")
        a = self.acq(s, p)
        s = self.clean_up(s, p, s.procs[p].conn, "RELEASE", a.expires)
        return self.set(s, p, pc="done", result="abandoned", renewing=False)

    def released(self, s: State, p: int, result: str) -> State:
        return self.set(s, p, pc="done", result="released" if result == "ok" else "lost before the release")

    def release_failed(self, s: State, p: int) -> State:
        # lease.py:196-200: logged, and retried in the background until the lease would expire.
        s = Network.abandon(s, p, "release")
        s = self.clean_up(s, p, s.procs[p].conn, "RELEASE", self.acq(s, p).expires)
        return self.set(s, p, pc="done", result="released in the background")

    # The cleanups of `Holdings`, lease.py:89-129: one at a time, retried with the backoff until the deadline.

    def clean_up(self, s: State, p: int, conn: int, operation: str, deadline: int) -> State:
        proc = s.procs[p]
        if proc.conn != conn or conn == NONE:  # the holdings ended: ClosedResourceError, dropped, :99-100
            return s
        s = self.set_proc(s, p, cleanups=(*proc.cleanups, (operation, deadline)))
        return self.next_cleanup(s, p)

    def next_cleanup(self, s: State, p: int) -> State:
        proc = s.procs[p]
        if proc.flying is not None or not proc.cleanups:
            return s
        (operation, deadline), rest = proc.cleanups[0], proc.cleanups[1:]
        s = self.set_proc(s, p, cleanups=rest, flying=(operation, deadline, "sent", s.now + self.cfg.request_timeout))
        return Network.request(s, proc.conn, p, "clean", operation)

    def cleanup_failed(self, s: State, p: int) -> State:
        flying = s.procs[p].flying
        assert flying is not None
        operation, deadline, _, _ = flying
        s = Network.abandon(s, p, "clean")
        if s.now + self.cfg.backoff >= deadline:  # :122-124: gave up; the server undoes it in time
            return self.next_cleanup(self.set_proc(s, p, flying=None), p)
        return self.set_proc(s, p, flying=(operation, deadline, "retry", s.now + self.cfg.backoff))

    def cleanup_retry(self, s: State, p: int) -> State:
        flying = s.procs[p].flying
        assert flying is not None
        operation, deadline, _, _ = flying
        s = self.set_proc(s, p, flying=(operation, deadline, "sent", s.now + self.cfg.request_timeout))
        return Network.request(s, s.procs[p].conn, p, "clean", operation)

    # Answers and pushes.

    def answer(self, s: State, p: int, channel: str, result: str) -> State:
        if channel == "ask":
            return self.answered(s, p, result)
        if channel == "renew":
            return self.renewed(s, p, result)
        if channel == "release":
            return self.released(s, p, result)
        s = self.set_proc(s, p, flying=None)  # any answer ends a cleanup, lease.py:127-129
        return self.next_cleanup(s, p)

    def notified(self, s: State, p: int) -> State:
        """`Locks.notified`, client.py:134-137: only a waiter still in `_wait` has an entry in `_waiters`."""
        a = self.acq(s, p)
        if self.cfg.modes[p] != "lock" or a.pc not in ("session", "ask", "wait"):
            return s
        s = self.set(s, p, woken=True)
        return self.wait(s, p) if a.pc == "wait" else s

    # Connections, `each_session` (core/sessions.py:14-30) and `_follow` (client.py:139-149).

    def disconnected(self, s: State, p: int) -> State:
        """The session closed on the client: requests on it fail at once, the holdings end and lose their leases,
        and the waiters wake (client.py:144-149, grpc/client.py:167-174)."""
        conn = s.procs[p].conn
        s = self.set_proc(s, p, conn=NONE, cleanups=(), flying=None)
        s = Network.abandon(s, p, "clean")
        s = s._replace(net=tuple(m for m in s.net if m[0] == "q" or m[1] != conn))
        a = self.acq(s, p)
        if a.pc == "ask":
            s = Network.abandon(s, p, "ask")
            return self.gave_up(s, p)
        if a.pc == "session" and self.cfg.modes[p] == "lock":
            return self.set(s, p, woken=True)
        if a.pc == "wait":
            return self.loop(self.set(s, p, head=True), p)
        if a.pc == "held":
            return self.lose(s, p, "the connection closed")
        if a.pc == "releasing":
            s = Network.abandon(s, p, "release")
            return self.set(s, p, pc="done", result="released in the background")
        return s

    def connected(self, s: State, p: int) -> State:
        conn = s.conns
        s = s._replace(conns=conn + 1, server=s.server._replace(alive=s.server.alive | {conn}))
        s = self.set_proc(s, p, conn=conn)
        a = self.acq(s, p)
        if a.pc == "session" and a.failed != conn:
            s = self.ask(s, p)
        return s

    def close(self, s: State, p: int) -> State:
        """`Locks.__aexit__`, client.py:97-107: leases lost, waits cancelled, then the connection closes."""
        a = self.acq(s, p)
        if a.pc == "held":
            s = self.lose(s, p, "the client closed")
        elif a.pc in ("session", "ask", "wait"):
            s = Network.abandon(s, p, "ask")
            s = self.set(s, p, pc="done", result="unavailable")
        elif a.pc == "releasing":
            s = Network.abandon(s, p, "release")
            s = self.set(s, p, pc="done", result="released in the background")
        s = self.disconnected(s, p)
        return self.set_proc(s, p, closed=True)

    def due(self, s: State, p: int) -> Iterator[tuple[str, State]]:
        """The timers due now; time does not advance while one is."""
        proc, a, now, tmo = s.procs[p], s.procs[p].acq, s.now, self.cfg.lock_timeout
        lock = self.cfg.modes[p] == "lock"
        if a.pc in ("session", "wait") and lock and tmo is not None and now >= tmo:
            yield f"a{p} times out: TimeoutError", self.finish(s, p, "timeout")
        if a.pc == "session" and now >= a.t:
            yield f"a{p} finds no session: UnavailableError", self.finish(s, p, "unavailable")
        if a.pc == "ask" and now >= a.t:
            yield f"a{p}'s ACQUIRE times out on c{a.holdings}", self.gave_up(Network.abandon(s, p, "ask"), p)
        if a.pc == "wait" and now >= a.t:
            yield f"a{p} polls again", self.loop(self.set(s, p, head=False), p)
        if a.pc == "held":
            if now >= a.expires:
                yield f"a{p}'s lease expires on the client", self.lose(s, p, "no renewal within the TTL")
            elif a.renew_at != NONE and now >= a.renew_at:
                yield f"a{p} renews", self.renew(s, p)
            elif a.renewing and now >= a.sent + self.cfg.request_timeout:
                yield f"a{p}'s RENEW times out", self.renew_failed(s, p)
        if a.pc == "releasing" and now >= a.t:
            yield f"a{p}'s RELEASE times out", self.release_failed(s, p)
        if proc.flying is not None and now >= proc.flying[3]:
            if proc.flying[2] == "sent":
                yield f"p{p}'s background {proc.flying[0]} times out", self.cleanup_failed(s, p)
            else:
                yield f"p{p} retries its background {proc.flying[0]}", self.cleanup_retry(s, p)


class Model:
    """The processes, the server and the network, and the steps between their states."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.server = Rules(cfg)
        self.client = Client(cfg)

    def initial(self) -> State:
        n = len(self.cfg.modes)
        acq = Acquisition("session", False, NONE, NONE, NONE, False, 0, 0, NONE, NONE, False, "")
        s = State(
            now=0,
            server=Server(NONE, NONE, 0, (), frozenset(range(n)), frozenset(), frozenset()),
            procs=tuple(Process(p, False, (), None, acq) for p in range(n)),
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
        _, conn, p, _ = pushed
        if s.procs[p].conn != conn:  # the client left that connection: the push goes nowhere
            yield from self.settle(kind, f"{label}, the notification of a{p} is lost", s)
            return
        yield from self.settle(kind, f"{label}, notifies a{p}", self.client.notified(s, p))
        if self.cfg.lose_notifications:  # pushWithoutAck, LockOperationServiceImpl.java:545-552
            yield from self.settle("lose", f"{label}, the notification of a{p} is lost", s)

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
            if proc.acq.pc == "held":
                yield "body", f"a{p}'s block ends", client.body_ends(s, p)
                if self.cfg.raises:
                    yield "raise", f"a{p}'s block raises", client.body_raises(s, p)
            if proc.acq.pc == "done" and proc.flying is None and not proc.cleanups:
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
    held = [p for p, proc in enumerate(s.procs) if proc.acq.pc == "held"]
    if len(held) < 2:
        return None
    if all(s.procs[p].acq.holdings in s.server.alive for p in held):
        return f"a{held[0]} and a{held[1]} both hold the lock, server owner a{s.server.owner}"
    return None


def cut_off_overlap(model: Model, s: State) -> str | None:
    held = [p for p, proc in enumerate(s.procs) if proc.acq.pc == "held"]
    if len(held) >= 2 and mutual_exclusion(model, s) is None:
        return f"a{held[0]} and a{held[1]} both hold the lock; one is on a connection the server closed"
    return None


def stale_belief(model: Model, s: State) -> str | None:
    """A lease that the client holds on a live connection while the server gives the lock to nobody or another."""
    for p, proc in enumerate(s.procs):
        a = proc.acq
        if a.pc == "held" and a.holdings in s.server.alive and s.server.owner != p and s.now < a.expires:
            return f"a{p} holds a lease until t={a.expires} on live c{a.holdings}, server owner a{s.server.owner}"
    return None


def _pending_cleanup(s: State, p: int, operation: str) -> bool:
    proc = s.procs[p]
    flying = proc.flying is not None and proc.flying[0] == operation
    return flying or any(op == operation for op, _ in proc.cleanups) or Network.pending(s, p, operation)


def abandoned_waiter(model: Model, s: State) -> str | None:
    """A live queue entry of an acquisition that left, on a connection that stays open, that nothing removes."""
    for owner, conn, deadline in s.server.queue:
        a = s.procs[owner].acq
        if (
            deadline > s.now
            and a.pc not in ("session", "ask", "wait")
            and conn in s.server.alive
            and s.procs[owner].conn == conn
            and not _pending_cleanup(s, owner, "CANCEL_WAIT")
        ):
            return f"a{owner} ({a.pc} {a.result}) stays queued on c{conn} until t={deadline}"
    return None


def orphan_grant(model: Model, s: State) -> str | None:
    """The server holds the lock for an acquisition that does not hold its lease, on a connection that stays
    open, with no RELEASE coming, beyond any deadline that the client knew of: others wait for the server's TTL."""
    srv = s.server
    if srv.owner == NONE or srv.owner_conn not in srv.alive or s.now > srv.end:
        return None
    p, cfg = srv.owner, model.cfg
    a = s.procs[p].acq
    if s.procs[p].conn != srv.owner_conn or a.pc in ("held", "releasing", "ask"):
        return None
    if _pending_cleanup(s, p, "RELEASE") or srv.end <= a.expires + cfg.request_timeout:
        return None
    return f"the server holds a{p}'s lock until t={srv.end}; a{p} is {a.pc} {a.result}".rstrip()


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
}


@dataclass
class Result:
    states: int = 0
    transitions: int = 0
    seconds: float = 0.0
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


# The configurations, each with the checks that fail in it on main. Mutual exclusion, apart from the cut-off caveat,
# and the end of every acquisition must hold in all of them; the other checks document real holes, which the report
# of each run prints as shortest traces (pytest -s).

CASES: dict[str, tuple[Config, set[str]]] = {
    # Connections close on either side first, the server cleans up later, requests in flight are applied or lost.
    # Blocks that raise are left to the other configurations, which keeps this one within a few seconds.
    "connection loss": (Config(horizon=6, drops=1, late=0, raises=False), {"cut-off overlap", "grant after cleanup"}),
    # Answers arrive after the request timeout, and the server applies requests whose caller gave up.
    "slow answers": (Config(horizon=7, drops=0, late=1), {"abandoned waiter", "orphan grant"}),
    "try_lock, connection loss": (
        Config(modes=("lock", "try"), horizon=5, drops=1, late=0, raises=False),
        {"cut-off overlap", "grant after cleanup"},
    ),
    "try_lock, slow answers": (
        Config(modes=("lock", "try"), horizon=6, drops=0, late=1),
        {"abandoned waiter", "orphan grant"},
    ),
    "lock timeout and client close": (
        Config(horizon=6, drops=0, late=0, closes=1, lock_timeout=3),
        {"grant after cleanup"},
    ),
}

EXHAUSTIVE_CASES: dict[str, Config] = {
    "two connection losses": Config(horizon=7, drops=2, late=0),
    "connection loss and slow answers": Config(horizon=5, drops=1, late=1),
    "three waiters": Config(modes=("lock", "lock", "lock"), horizon=4, drops=1, late=0, raises=False),
    "everything": Config(horizon=4, drops=1, late=1, errors=1, closes=1, lock_timeout=3),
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
    _check(name, EXHAUSTIVE_CASES[name])


def test_a_server_ttl_cap_below_the_renewal_interval_breaks_mutual_exclusion() -> None:
    # nacos.lock.max_expire_time lowers the TTL on the server alone: here 1 tick against a renewal every 2.
    cfg = Config(ttl=6, server_max_ttl=1, horizon=5, drops=0, late=0, lose_notifications=False, raises=False)
    result = explore(cfg)
    _report("server TTL cap", result)
    assert {"mutual exclusion", "stale belief"} <= set(result.traces)
    # A cap of at least the renewal interval keeps the lock between renewals.
    assert "mutual exclusion" not in explore(replace(cfg, server_max_ttl=2)).traces


@pytest.mark.parametrize(
    ("variant", "failing"),
    [
        pytest.param({}, {"abandoned waiter", "orphan grant"}, id="main"),
        pytest.param({"cancel_after_error": True}, {"orphan grant"}, id="fix-4"),
        pytest.param({"cancel_after_error": True, "release_unknown_grant": True}, set(), id="fix-4-and-release"),
    ],
)
def test_an_acquire_answered_with_an_error(variant: dict[str, bool], failing: set[str]) -> None:
    # The server answers one ACQUIRE with an error, as for a Raft write that timed out, after applying it or not.
    result = _check(f"ACQUIRE error {variant}", replace(Config(horizon=5, drops=0, late=0, errors=1), **variant))
    assert set(result.traces) == failing


def test_undoing_an_unanswered_acquire_misses_one_that_applies_late() -> None:
    # The suggested RELEASE and CANCEL_WAIT can reach the server before the ACQUIRE they undo.
    cfg = Config(horizon=7, drops=0, late=1, cancel_after_error=True, release_unknown_grant=True)
    result = _check("slow answers, fix (4) and release", cfg)
    assert set(result.traces) == {"abandoned waiter", "orphan grant"}
