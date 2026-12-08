"""Measure where the time of an asyncnacos call goes: its own Python, grpc, protobuf, msgspec, or the server.

Run it with `uv run python benchmarks/overhead.py [--server HOST:PORT]`; benchmarks/README.md says what each number
means. It measures against three servers:

- `fake`: the FakeNacos of tests/support in this process, on the event loop of the client. No network, but the fake
  runs its Python on the same loop, so the numbers include its cost.
- `fake-proc`: the same FakeNacos in a process of its own, which leaves the client process alone with the client.
- `real`: the Nacos server named by `--server`, if given.

It reaches into private attributes of the clients (`_open`, `_current`, `_unary`) on purpose: the "floor" rows send the
same request through the very connection of the client without any of its code.
"""

import argparse
import asyncio
import cProfile
import gc
import hashlib
import io
import itertools
import logging
import platform
import pstats
import statistics
import subprocess
import sys
import time
import timeit
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, redirect_stdout
from dataclasses import dataclass, field
from importlib.metadata import version
from pathlib import Path
from typing import Any

import grpc
import httpx
import msgspec

from asyncnacos.auth import PasswordAuth
from asyncnacos.config import ConfigClient
from asyncnacos.config import client as config_client
from asyncnacos.config.models import ConfigDraft
from asyncnacos.exceptions import NacosError
from asyncnacos.lock import LockClient
from asyncnacos.naming import Instance, NamingClient, ServiceKey, subscriptions
from asyncnacos.naming import client as naming_client
from asyncnacos.protocol import Resource, decode, encode
from asyncnacos.protocol.messages import naming as wire
from asyncnacos.protocol.messages.config import (
    ConfigBatchListenRequest,
    ConfigChangeBatchListenResponse,
    ConfigChangeNotifyRequest,
    ConfigContext,
    ConfigPublishRequest,
    ConfigPublishResponse,
    ConfigQueryRequest,
    ConfigQueryResponse,
)
from asyncnacos.protocol.messages.lock import (
    LockInstance,
    LockOperation,
    LockOperationRequest,
    LockOperationResponse,
    LockResult,
)
from asyncnacos.protocol.payload import decode_payload, encode_payload
from asyncnacos.sync import SyncConfigClient
from asyncnacos.transport.address import Address
from asyncnacos.transport.grpc.connection import ConnectionSettings, open_connection
from asyncnacos.transport.http import HttpResponse, HttpxTransport
from asyncnacos.utils.backoff import Backoff

# The fakes of the unit tests, which are not part of the package.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from support.fake_nacos import FakeNacos

DEFAULT_GROUP = "DEFAULT_GROUP"
SERVICE = "bench-svc"
CONCURRENCY = 100
PASSWORD = "asyncnacos-test-password"
TIMEOUT = 5.0
GRPC_OFFSET = 1000


# --------------------------------------------------------------------------------------------------------------------
# Statistics
# --------------------------------------------------------------------------------------------------------------------


@dataclass
class Run:
    """The samples of one measurement: one latency in ns per operation, over `rounds` rounds."""

    latencies: list[int] = field(default_factory=list)
    round_medians: list[float] = field(default_factory=list)
    wall: float = 0.0
    cpu: float = 0.0

    @property
    def ops(self) -> int:
        return len(self.latencies)

    @property
    def median_us(self) -> float:
        return statistics.median(self.latencies) / 1000

    @property
    def p99_us(self) -> float:
        ordered = sorted(self.latencies)
        return ordered[int(0.99 * (len(ordered) - 1))] / 1000

    @property
    def throughput(self) -> float:
        return self.ops / self.wall

    @property
    def cpu_us(self) -> float:
        """CPU time of the whole process per operation, all threads; nan where it was not measured."""
        return self.cpu / self.ops * 1e6 if self.cpu else float("nan")

    @property
    def spread(self) -> float:
        """The range of the medians of the rounds, relative to their median: how stable the measurement is."""
        if len(self.round_medians) < 2:
            return 0.0
        return (max(self.round_medians) - min(self.round_medians)) / statistics.median(self.round_medians)


@dataclass
class Row:
    section: str
    target: str
    label: str
    run: Run
    ref: Run | None = None
    ref_name: str = "L0"
    concurrent: bool = False

    def share(self) -> str:
        """The part of the time that is not the reference's: the extra that the code above the reference costs."""
        if self.ref is None:
            return ""
        if self.concurrent:
            value = 1 - self.run.throughput / self.ref.throughput
        else:
            value = 1 - self.ref.median_us / self.run.median_us
        return f"{value:.0%}"

    def cpu_share(self) -> str:
        """The same share of CPU time, which a server-bound run with many tasks shows where its throughput cannot."""
        if self.ref is None or not self.ref.cpu or not self.run.cpu:
            return ""
        return f"{1 - self.ref.cpu_us / self.run.cpu_us:.0%}"


class Results:
    def __init__(self) -> None:
        self.rows: list[Row] = []

    def add(self, section: str, target: str, label: str, run: Run, **kwargs: Any) -> Run:
        self.rows.append(Row(section, target, label, run, **kwargs))
        return run

    def print(self) -> None:
        for section in sorted({row.section for row in self.rows}):
            print(f"\n### {section}\n")
            print(
                "| target | operation | median us | p99 us | ops/s | cpu us/op | spread | above ref | cpu above ref |"
            )
            print("|---|---|--:|--:|--:|--:|--:|--:|--:|")
            for row in (row for row in self.rows if row.section == section):
                run = row.run
                ref = f"{row.share()} (vs {row.ref_name})" if row.ref is not None else ""
                print(
                    f"| {row.target} | {row.label} | {run.median_us:,.1f} | {run.p99_us:,.1f} | {run.throughput:,.0f}"
                    f" | {'-' if run.cpu == 0 else f'{run.cpu_us:,.1f}'} | {run.spread:.0%} | {ref} | {row.cpu_share()} |"
                )


@dataclass
class Config:
    iterations: int
    rounds: int
    warmup: int
    push: int

    def count(self, target: "Target", slow: bool = False) -> int:
        """The operations per round; a real server needs far fewer of the slow ones, which it writes to disk."""
        return max(2 * CONCURRENCY, self.iterations // 10) if slow and target.real else self.iterations


async def measure(op: Callable[[int], Awaitable[object]], cfg: Config, n: int, *, concurrency: int = 1) -> Run:
    """Run `op(worker)` `n` times per round on `concurrency` tasks, after a warm-up, and time each call."""

    async def worker(worker_id: int, count: int, latencies: list[int]) -> None:
        for _ in range(count):
            start = time.perf_counter_ns()
            await op(worker_id)
            latencies.append(time.perf_counter_ns() - start)

    async def one_round(count: int) -> list[int]:
        latencies: list[int] = []
        if concurrency == 1:
            await worker(0, count, latencies)
        else:
            await asyncio.gather(*(worker(k, max(1, count // concurrency), latencies) for k in range(concurrency)))
        return latencies

    await one_round(max(cfg.warmup, concurrency))
    run = Run()
    for _ in range(cfg.rounds):
        gc.collect()
        wall, cpu = time.perf_counter(), time.process_time()
        latencies = await one_round(n)
        run.wall += time.perf_counter() - wall
        run.cpu += time.process_time() - cpu
        run.latencies += latencies
        run.round_medians.append(statistics.median(latencies))
    return run


def measure_blocking(op: Callable[[], object], cfg: Config, n: int) -> Run:
    """Like `measure` for a blocking call on the main thread, one at a time."""
    for _ in range(cfg.warmup):
        op()
    run = Run()
    for _ in range(cfg.rounds):
        gc.collect()
        latencies: list[int] = []
        wall, cpu = time.perf_counter(), time.process_time()
        for _ in range(n):
            start = time.perf_counter_ns()
            op()
            latencies.append(time.perf_counter_ns() - start)
        run.wall += time.perf_counter() - wall
        run.cpu += time.process_time() - cpu
        run.latencies += latencies
        run.round_medians.append(statistics.median(latencies))
    return run


# --------------------------------------------------------------------------------------------------------------------
# The servers
# --------------------------------------------------------------------------------------------------------------------


def _md5(content: str) -> str:
    return hashlib.md5(content.encode(), usedforsecurity=False).hexdigest()


def wire_hosts(count: int, extra: int = 0) -> list[wire.Instance]:
    """The instances of a service as the server sends them; `extra` changes the port of the first one."""
    return [
        wire.Instance(
            instance_id=f"10.1.{i // 250}.{i % 250}#8080#DEFAULT#{DEFAULT_GROUP}@@{SERVICE}",
            ip=f"10.1.{i // 250}.{i % 250}",
            port=8080 + (extra if i == 0 else 0),
            cluster_name="DEFAULT",
            service_name=f"{DEFAULT_GROUP}@@{SERVICE}",
            metadata={"version": "1.4", "zone": "a", "preserved.register.source": "SPRING_CLOUD"},
        )
        for i in range(count)
    ]


def wire_info(hosts: list[wire.Instance], last_ref_time: int) -> wire.ServiceInfo:
    return wire.ServiceInfo(
        name=SERVICE,
        group_name=DEFAULT_GROUP,
        clusters="",
        hosts=hosts,
        last_ref_time=last_ref_time,
        checksum="0",
        all_ips=True,
    )


def install_handlers(fake: FakeNacos, content: str, instances: int) -> dict[tuple[str, str], str]:
    """Make `fake` answer the requests of the benchmark; return its configuration store."""
    store: dict[tuple[str, str], str] = {}
    hosts = wire_hosts(instances)
    now = int(time.time() * 1000)

    def key(message: Any) -> tuple[str, str]:
        return (message.data_id or "", message.group or "")

    def query(message: ConfigQueryRequest, headers: Any) -> ConfigQueryResponse:
        text = store.get(key(message), content)
        return ConfigQueryResponse(content=text, md5=_md5(text), content_type="yaml", last_modified=now)

    def publish(message: ConfigPublishRequest, headers: Any) -> ConfigPublishResponse:
        store[key(message)] = message.content or ""
        return ConfigPublishResponse()

    def listen(message: ConfigBatchListenRequest, headers: Any) -> ConfigChangeBatchListenResponse:
        changed = [
            ConfigContext(group=each.group, data_id=each.data_id, tenant=each.tenant)
            for each in message.config_listen_contexts
            if _md5(store.get((each.data_id or "", each.group or ""), content)) != each.md5
        ]
        return ConfigChangeBatchListenResponse(changed_configs=changed if message.listen else [])

    def lock(message: LockOperationRequest, headers: Any) -> LockOperationResponse:
        return LockOperationResponse(result=True, lock_result=LockResult(success=True, reentrant_count=1))

    fake.handle(ConfigQueryRequest, query)
    fake.handle(ConfigPublishRequest, publish)
    fake.handle(ConfigBatchListenRequest, listen)
    fake.handle(LockOperationRequest, lock)
    fake.handle(wire.ServiceQueryRequest, lambda m, h: wire.QueryServiceResponse(service_info=wire_info(hosts, now)))
    fake.handle(
        wire.SubscribeServiceRequest, lambda m, h: wire.SubscribeServiceResponse(service_info=wire_info(hosts, now))
    )
    return store


def serve(kind: str, content: str, instances: int) -> None:
    """The `--serve` mode: a FakeNacos, or a server that answers bytes, that prints its port until stdin closes."""

    async def run() -> None:
        if kind == "fake":
            async with FakeNacos() as fake:
                install_handlers(fake, content, instances)
                print(fake.address.port, flush=True)
                await asyncio.to_thread(sys.stdin.read)
        else:
            server, port = await null_server(null_answer(content))
            print(port, flush=True)
            await asyncio.to_thread(sys.stdin.read)
            await server.stop(grace=None)

    logging.disable(logging.CRITICAL)
    asyncio.run(run())


def spawn(kind: str, args: argparse.Namespace) -> tuple[subprocess.Popen[str], int]:
    """Start a server of `kind` in a process of its own and return it with its port."""
    command = [sys.executable, __file__, "--serve", kind, "--instances", str(args.instances)]
    command += ["--content-bytes", str(args.content_bytes)]
    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert child.stdout is not None
    return child, int(child.stdout.readline())


def null_answer(content: str) -> bytes:
    return encode(ConfigQueryResponse(content=content, md5=_md5(content), content_type="yaml"))


async def null_server(payload: bytes) -> tuple[grpc.aio.Server, int]:
    """A gRPC server that answers every call with `payload` without looking at the request."""

    async def answer(data: bytes, context: grpc.aio.ServicerContext) -> bytes:
        return payload

    server = grpc.aio.server()
    server.add_generic_rpc_handlers(
        [grpc.method_handlers_generic_handler("Request", {"request": grpc.unary_unary_rpc_method_handler(answer)})]
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, port


@dataclass
class Target:
    name: str
    servers: list[str]
    offset: int
    real: bool = False
    password: str | None = None
    fake: FakeNacos | None = None
    http: "InstantLogin | None" = None
    state: dict[tuple[str, str], str] = field(default_factory=dict)

    def args(self, **extra: Any) -> dict[str, Any]:
        auth = PasswordAuth("nacos", self.password or "x")
        args: dict[str, Any] = {
            "servers": self.servers,
            "grpc_port_offset": self.offset,
            "timeout": TIMEOUT,
            "auth": auth,
        }
        if self.http is not None:
            args["http"] = self.http
        return args | extra


class InstantLogin:
    """The HTTP transport of the fake targets: it answers a login from memory, so that only the client's side is timed."""

    body = msgspec.json.encode({"accessToken": "t" * 200, "tokenTtl": 18000, "globalAdmin": True})

    async def send(self, method: str, url: str, **kwargs: Any) -> HttpResponse:
        return HttpResponse(200, self.body)


def ensure_admin(server: str) -> None:
    """Set the administrator password of a fresh 3.x server, as tests/integration/conftest.py does."""
    response = httpx.post(f"http://{server}/nacos/v3/auth/user/admin", data={"password": PASSWORD})
    if response.status_code != 404:
        response.raise_for_status()


# --------------------------------------------------------------------------------------------------------------------
# What the floors send
# --------------------------------------------------------------------------------------------------------------------


def rpc_of(client: Any) -> Any:
    opened = client._open
    return getattr(opened, "rpc", None) or opened.configs._rpc


Sent = tuple[Any, dict[str, str], Resource]
"""A request, its extra headers and what it acts on."""


class Floor:
    """The bare gRPC calls of an operation: the requests pre-encoded, sent on the connection of the client.

    Nothing of asyncnacos runs per call: no encoding, no decoding, no retry logic, no signer. What is left is
    grpc.aio, the server and the network, which no client can go below.
    """

    def __init__(self, rpc: Any, requests: Callable[[int], list[Sent]]) -> None:
        self._connection = rpc._current.value
        self._signer = rpc._signer
        self._requests = requests
        self._payloads: dict[int, list[bytes]] = {}

    async def __call__(self, worker: int = 0) -> None:
        if worker not in self._payloads:
            self._payloads[worker] = [
                encode(message, {**extra, **self._signer.headers(resource)}, self._connection._client_ip)
                for message, extra, resource in self._requests(worker)
            ]
        for payload in self._payloads[worker]:
            await self._connection._unary(payload, timeout=TIMEOUT)


def config_resource(message: Any) -> Resource:
    return Resource(module="config", namespace="", group=message.group or "", name=message.data_id or "")


# --------------------------------------------------------------------------------------------------------------------
# The sections
# --------------------------------------------------------------------------------------------------------------------


async def config_section(target: Target, cfg: Config, results: Results, config: ConfigClient, content: str) -> None:
    rpc = rpc_of(config)
    connection = rpc._current.value
    request = ConfigQueryRequest(data_id="bench", group=DEFAULT_GROUP, tenant="")
    resource = config_resource(request)
    headers = {"notify": "false", **rpc._signer.headers(resource)}
    floor_get = Floor(rpc, lambda worker: [(request, {"notify": "false"}, resource)])
    section = "1. ConfigClient get / publish"
    n = cfg.count(target)

    async def codec(_: int) -> None:
        data = await connection._unary(encode(request, headers, connection._client_ip), timeout=TIMEOUT)
        decode(data)

    async def conn_request(_: int) -> None:
        await connection.request(request, headers=headers, timeout=TIMEOUT)

    async def rpc_request(_: int) -> None:
        await rpc.request(request, resource=resource, headers={"notify": "false"})

    async def get(_: int) -> None:
        await config.get("bench")

    ladder = [
        ("L0 bare grpc call (floor)", floor_get),
        ("L1 + encode/decode", codec),
        ("L2 + Connection.request", conn_request),
        ("L3 + Rpc.request (retry, signer, check)", rpc_request),
        ("L4 ConfigClient.get", get),
    ]
    for concurrency in (1, CONCURRENCY):
        runs = [await measure(op, cfg, n, concurrency=concurrency) for _, op in ladder]
        suffix = "" if concurrency == 1 else f" x{concurrency} tasks"
        for (label, _), run in zip(ladder, runs, strict=True):
            ref = None if run is runs[0] else runs[0]
            results.add(section, target.name, label + suffix, run, ref=ref, concurrent=concurrency > 1)

    counter = itertools.count()

    async def publish(worker: int) -> None:
        await config.publish(f"bench-{worker}", content + str(next(counter)), type="yaml")

    def publish_messages(worker: int) -> list[Sent]:
        request = ConfigPublishRequest(
            data_id=f"bench-{worker}",
            group=DEFAULT_GROUP,
            tenant="",
            content=content,
            addition_map={"type": "yaml", "encryptedDataKey": ""},
        )
        return [(request, {}, config_resource(request))]

    floor_publish = Floor(rpc, publish_messages)
    for concurrency in (1, CONCURRENCY):
        count = cfg.count(target, slow=True)
        floor = await measure(floor_publish, cfg, count, concurrency=concurrency)
        run = await measure(publish, cfg, count, concurrency=concurrency)
        suffix = "" if concurrency == 1 else f" x{concurrency} tasks"
        results.add(section, target.name, "publish: bare grpc call (floor)" + suffix, floor, concurrent=concurrency > 1)
        results.add(
            section, target.name, "publish: ConfigClient.publish" + suffix, run, ref=floor, concurrent=concurrency > 1
        )


async def naming_section(target: Target, cfg: Config, results: Results, naming: NamingClient, instances: int) -> None:
    section = f"2. NamingClient list_instances / select_one ({instances} instances)"
    rpc = rpc_of(naming)
    query = wire.ServiceQueryRequest(namespace="public", service_name=SERVICE, group_name=DEFAULT_GROUP, cluster="")
    resource = Resource(module="naming", namespace="public", group=DEFAULT_GROUP, name=SERVICE)
    floor = Floor(rpc, lambda worker: [(query, {}, resource)])
    n = cfg.count(target)

    async def listing(_: int) -> None:
        await naming.list_instances(SERVICE)

    async def selecting(_: int) -> None:
        await naming.select_one(SERVICE)

    for concurrency in (1, CONCURRENCY):
        suffix = "" if concurrency == 1 else f" x{concurrency} tasks"
        base = await measure(floor, cfg, n, concurrency=concurrency)
        results.add(
            section, target.name, "not followed: bare grpc call (floor)" + suffix, base, concurrent=concurrency > 1
        )
        for label, op in (("list_instances", listing), ("select_one", selecting)):
            run = await measure(op, cfg, n, concurrency=concurrency)
            results.add(
                section, target.name, f"not followed: {label}" + suffix, run, ref=base, concurrent=concurrency > 1
            )

    async with naming.subscribe(SERVICE) as updates:
        first = await anext(updates)
        assert len(first.instances) == instances, f"the service has {len(first.instances)} instances"

        async def no_network(*args: Any, **kwargs: Any) -> None:
            raise AssertionError("a followed service went to the network")

        request = rpc.request
        rpc.request = no_network
        try:
            for concurrency in (1, CONCURRENCY):
                suffix = "" if concurrency == 1 else f" x{concurrency} tasks"
                for label, op in (("list_instances", listing), ("select_one", selecting)):
                    run = await measure(op, cfg, n, concurrency=concurrency)
                    results.add(section, target.name, f"subscribed: {label}" + suffix, run, concurrent=concurrency > 1)
        finally:
            del rpc.request
            assert rpc.request == request


async def lock_section(target: Target, cfg: Config, results: Results, locks: LockClient) -> None:
    section = "4. LockClient try_lock + release"
    rpc = rpc_of(locks)

    def messages(worker: int) -> list[Sent]:
        key = f"bench-lock-{worker}"
        instance = LockInstance(key=key, expired_time=30000, lock_type="NACOS_LOCK", owner=f"floor-{worker}")
        resource = Resource(module="lock", name=key)
        return [
            (LockOperationRequest(lock_instance=instance, lock_operation_enum=operation), {}, resource)
            for operation in (LockOperation.ACQUIRE, LockOperation.RELEASE)
        ]

    floor = Floor(rpc, messages)
    count = cfg.count(target, slow=True)

    def attempt(renew: bool) -> Callable[[int], Awaitable[None]]:
        async def op(worker: int) -> None:
            async with locks.try_lock(f"bench-lock-{worker}", renew=renew) as lease:
                assert lease is not None

        return op

    for concurrency in (1, CONCURRENCY):
        suffix = "" if concurrency == 1 else f" x{concurrency} tasks, a key each"
        base = await measure(floor, cfg, count, concurrency=concurrency)
        results.add(section, target.name, "2 bare grpc calls (floor)" + suffix, base, concurrent=concurrency > 1)
        for renew in (True, False):
            run = await measure(attempt(renew), cfg, count, concurrency=concurrency)
            results.add(
                section, target.name, f"try_lock, renew={renew}" + suffix, run, ref=base, concurrent=concurrency > 1
            )


async def push_section(
    target: Target,
    cfg: Config,
    results: Results,
    config: ConfigClient,
    naming: NamingClient,
    others: Any,
    instances: int,
) -> None:
    """The time from a change on the server to the value that the watch or subscription yields."""
    section = "3. Push latency: change -> value yielded"
    n = cfg.push // 10 if target.real else cfg.push
    n = max(20, n - n % 2)
    fake = target.fake

    def connection_of(module: str) -> Any:
        assert fake is not None
        return next(each for each in fake.connections if each.setup.labels.get("module") == module)

    async def timed(change: Callable[[int], Awaitable[None]], values: Any, check: Callable[[Any, int], bool]) -> Run:
        run = Run()
        await anext(values)
        for i in range(-4, n):
            start = time.perf_counter_ns()
            await change(i)
            while not check(await anext(values), i):
                pass
            if i >= 0:
                run.latencies.append(time.perf_counter_ns() - start)
        return sequential(run)

    async with config.watch("bench-push") as values:
        if fake is not None:
            store = target.state

            async def notify(i: int) -> None:
                store[("bench-push", DEFAULT_GROUP)] = f"v{i}"
                await connection_of("config").push(ConfigChangeNotifyRequest(data_id="bench-push", group=DEFAULT_GROUP))

            run = await timed(notify, values, lambda item, i: item is not None and item.content == f"v{i}")
            results.add(section, target.name, "config.watch (push, query, yield)", run)
        elif others is not None:

            async def write(i: int) -> None:
                await others.config.publish("bench-push", f"v{i}")

            run = await timed(write, values, lambda item, i: item is not None and item.content == f"v{i}")
            results.add(section, target.name, "config.watch (publish call + push + query)", run)

    async with naming.subscribe(SERVICE) as updates:
        if fake is not None:
            now = int(time.time() * 1000)

            async def notify_naming(i: int) -> None:
                info = wire_info(wire_hosts(instances, extra=i + 1000), now + i + 1000)
                await connection_of("naming").push(
                    wire.NotifySubscriberRequest(
                        namespace="public", service_name=SERVICE, group_name=DEFAULT_GROUP, service_info=info
                    )
                )

            def seen(info: Any, i: int) -> bool:
                return info.instances[0].port == 8080 + i + 1000

            run = await timed(notify_naming, updates, seen)
            results.add(section, target.name, f"naming.subscribe, {instances} instances (push, yield)", run)
        elif others is not None:
            extra = Instance(ip="10.9.9.9", port=9999)

            registered = AsyncExitStack()

            async def toggle(i: int) -> None:
                if i % 2 == 0:
                    await registered.enter_async_context(others.naming.register(SERVICE, extra))
                else:
                    await registered.aclose()

            def has(info: Any, i: int) -> bool:
                return (len(info.instances) == instances + 1) == (i % 2 == 0)

            run = await timed(toggle, updates, has)
            results.add(section, target.name, "naming.subscribe (register/deregister call + push)", run)


async def open_close_section(target: Target, cfg: Config, results: Results) -> None:
    section = "5. Client open / close"
    count = 30 if target.real else 100
    warm = 5
    enter, leave, login, connect = Run(), Run(), Run(), Run()
    address = Address.parse(target.servers[0])

    async def handle(request: Any) -> None:
        return None

    settings = ConnectionSettings(
        port_offset=target.offset, labels={"source": "sdk", "module": "config"}, tenant="", tls=None, timeout=TIMEOUT
    )
    async with AsyncExitStack() as stack:
        # A fresh client makes a fresh HTTP transport, so its login includes the TCP connect; this one reuses its own.
        http = target.http or await stack.enter_async_context(HttpxTransport())
        for i in range(count + warm):
            gc.collect()
            client = ConfigClient(**target.args())
            t0 = time.perf_counter_ns()
            await client.__aenter__()
            t1 = time.perf_counter_ns()
            await client.__aexit__(None, None, None)
            t2 = time.perf_counter_ns()
            auth = PasswordAuth("nacos", target.password or "x")
            async with auth.login(
                http, lambda: [address], scheme="http", context_path="/nacos", timeout=TIMEOUT, backoff=Backoff()
            ):
                t3 = time.perf_counter_ns()
            t4 = time.perf_counter_ns()
            async with open_connection(address, settings, handle):
                pass
            t6 = time.perf_counter_ns()
            if i >= warm:
                enter.latencies.append(t1 - t0)
                leave.latencies.append(t2 - t1)
                login.latencies.append(t3 - t2)
                connect.latencies.append(t6 - t4)
    results.add(
        section, target.name, "ConfigClient enter: login + connect + handshake + background tasks", sequential(enter)
    )
    results.add(section, target.name, "ConfigClient exit", sequential(leave))
    results.add(section, target.name, "part of enter: PasswordAuth.login, HTTP, warm connection", sequential(login))
    results.add(section, target.name, "part of enter: gRPC connect + handshake + close, no login", sequential(connect))


def sequential(run: Run) -> Run:
    """Fill the totals of a run whose latencies were taken one after another and whose CPU time was not."""
    run.wall = sum(run.latencies) / 1e9
    run.round_medians = [statistics.median(run.latencies)]
    return run


@dataclass
class Others:
    """A second pair of clients, which change things on the real server for the push measurements."""

    config: ConfigClient
    naming: NamingClient


async def run_target(target: Target, cfg: Config, results: Results, content: str, instances: int) -> None:
    print(f"... {target.name}", file=sys.stderr, flush=True)
    async with AsyncExitStack() as stack:
        config = await stack.enter_async_context(ConfigClient(**target.args()))
        naming = await stack.enter_async_context(NamingClient(**target.args()))
        locks: LockClient | None = await stack.enter_async_context(LockClient(**target.args()))
        try:
            async with locks.try_lock("bench-probe"):
                pass
        except NacosError as exc:
            print(f"    no locks on {target.name}: {exc}", file=sys.stderr)
            locks = None
        others = None
        if target.real:
            others = Others(
                await stack.enter_async_context(ConfigClient(**target.args())),
                await stack.enter_async_context(NamingClient(**target.args())),
            )
            registrar = others.naming
            await stack.enter_async_context(
                registrar.register(
                    SERVICE, *(Instance(ip=f"10.1.{i // 250}.{i % 250}", port=8080) for i in range(instances))
                )
            )
        await config.publish("bench", content, type="yaml")
        await config_section(target, cfg, results, config, content)
        if target.real:
            for _ in range(100):
                if len(await naming.list_instances(SERVICE)) == instances:
                    break
                await asyncio.sleep(0.1)
        await naming_section(target, cfg, results, naming, instances)
        if locks is not None:
            await lock_section(target, cfg, results, locks)
        if target.fake is not None or others is not None:
            await push_section(target, cfg, results, config, naming, others, instances)
    await open_close_section(target, cfg, results)
    if target.fake is not None:
        target.fake.received.clear()


# --------------------------------------------------------------------------------------------------------------------
# The null floor and the profile
# --------------------------------------------------------------------------------------------------------------------


NULL_REQUEST = encode(
    ConfigQueryRequest(data_id="bench", group=DEFAULT_GROUP, tenant=""), {"notify": "false"}, "127.0.0.1"
)
FLOOR_SECTION = "1b. The floor of grpc.aio itself"


async def null_floor(cfg: Config, results: Results, content: str, own_port: int) -> None:
    """Bare grpc.aio calls to servers that answer bytes without looking: the floor of grpc.aio on this machine."""
    server, port = await null_server(null_answer(content))
    for name, target_port in (("null server, in this process", port), ("null server, own process", own_port)):
        async with grpc.aio.insecure_channel(f"127.0.0.1:{target_port}") as channel:
            call = channel.unary_unary("/Request/request")

            async def op(_: int, call: Any = call) -> None:
                await call(NULL_REQUEST, timeout=TIMEOUT)

            for concurrency in (1, CONCURRENCY):
                suffix = "" if concurrency == 1 else f" x{concurrency} tasks"
                run = await measure(op, cfg, cfg.iterations, concurrency=concurrency)
                results.add(FLOOR_SECTION, name, "grpc.aio bare call" + suffix, run, concurrent=concurrency > 1)
    await server.stop(grace=None)


def blocking_floor(port: int, cfg: Config, results: Results) -> None:
    """Bare calls of the blocking grpc API to the null server in its own process: one thread, then eight."""
    with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
        call = channel.unary_unary("/Request/request")
        run = measure_blocking(lambda: call(NULL_REQUEST, timeout=TIMEOUT), cfg, cfg.iterations)
        results.add(FLOOR_SECTION, "null server, own process", "blocking grpc bare call, 1 thread", run)
        threads = 8
        latencies: list[int] = []

        def work(_: int) -> None:
            for _ in range(cfg.iterations // threads):
                start = time.perf_counter_ns()
                call(NULL_REQUEST, timeout=TIMEOUT)
                latencies.append(time.perf_counter_ns() - start)

        with ThreadPoolExecutor(threads) as pool:
            list(pool.map(work, range(threads)))
            latencies.clear()
            wall, cpu = time.perf_counter(), time.process_time()
            list(pool.map(work, range(threads)))
        threaded = Run(latencies=latencies, wall=time.perf_counter() - wall, cpu=time.process_time() - cpu)
        threaded.round_medians = [statistics.median(latencies)]
        results.add(FLOOR_SECTION, "null server, own process", f"blocking grpc bare call, {threads} threads", threaded)


CATEGORIES = (
    "asyncnacos (ours)",
    "grpc",
    "protobuf",
    "msgspec",
    "anyio",
    "asyncio",
    "idle (event loop waits)",
    "other stdlib/builtins",
)


def category(file: str, name: str) -> str:
    path = file.replace("\\", "/")
    if (
        "/asyncnacos/protocol/_proto/" in path
        or "google/protobuf" in path
        or "_upb" in name
        or "google.protobuf" in name
    ):
        return "protobuf"
    if "/src/asyncnacos/" in path:
        return "asyncnacos (ours)"
    if "/grpc/" in path or "grpc._cython" in name:
        return "grpc"
    if "msgspec" in path or "msgspec" in name:
        return "msgspec"
    if "/anyio/" in path:
        return "anyio"
    if any(word in name for word in ("kqueue", "epoll", "select.poll", "method 'control'", "method 'poll'")):
        return "idle (event loop waits)"
    if "/asyncio/" in path or "selectors.py" in path:
        return "asyncio"
    return "other stdlib/builtins"


IDLE = "idle (event loop waits)"


@dataclass
class Profiled:
    name: str
    profile: cProfile.Profile
    wall: float
    calls: int


async def profile_async(name: str, op: Callable[[], Awaitable[object]], cfg: Config) -> Profiled:
    for _ in range(cfg.warmup):
        await op()
    gc.collect()
    profile = cProfile.Profile()
    start = time.perf_counter()
    profile.enable()
    for _ in range(cfg.iterations):
        await op()
    profile.disable()
    return Profiled(name, profile, time.perf_counter() - start, cfg.iterations)


def profile_blocking(name: str, op: Callable[[], object], cfg: Config) -> Profiled:
    for _ in range(cfg.warmup):
        op()
    gc.collect()
    profile = cProfile.Profile()
    start = time.perf_counter()
    profile.enable()
    for _ in range(cfg.iterations):
        op()
    profile.disable()
    return Profiled(name, profile, time.perf_counter() - start, cfg.iterations)


async def profile_section(target: Target, cfg: Config, content: str) -> list[Profiled]:
    """Profile the hot paths against `target`, whose server is in another process, so that only the client shows."""
    async with (
        ConfigClient(**target.args()) as config,
        NamingClient(**target.args()) as naming,
        LockClient(**target.args()) as locks,
    ):
        await config.publish("bench", content, type="yaml")
        request = ConfigQueryRequest(data_id="bench", group=DEFAULT_GROUP, tenant="")
        floor = Floor(rpc_of(config), lambda worker: [(request, {"notify": "false"}, config_resource(request))])

        async def get() -> None:
            await config.get("bench")

        async def bare() -> None:
            await floor()

        async def lock() -> None:
            async with locks.try_lock("bench-lock"):
                pass

        async def listing() -> None:
            await naming.list_instances(SERVICE)

        return [
            await profile_async(name, op, cfg)
            for name, op in (
                ("bare grpc call (floor)", bare),
                ("ConfigClient.get", get),
                ("try_lock + release", lock),
                ("list_instances, not followed", listing),
            )
        ]


def attribute(item: Profiled) -> tuple[dict[str, float], pstats.Stats]:
    stats = pstats.Stats(item.profile)
    totals = dict.fromkeys(CATEGORIES, 0.0)
    for (file, _, name), (_, _, tottime, _, _) in stats.stats.items():  # type: ignore[attr-defined]
        totals[category(file, name)] += tottime
    return totals, stats


def report_profiles(title: str, items: list[Profiled], top: int, top_for: tuple[str, ...]) -> None:
    print(f"\n### {title}\n")
    print(
        "Self time per call in us, by where the code lives, under cProfile (which inflates the time of Python code,"
        " and charges C code that it cannot see, such as the C core of grpc, to the Python function that calls it)."
        " `idle` is the event loop waiting in `select`, for the server and the network. The share is of the busy"
        " time, `idle` excluded.\n"
    )
    attributed = {item.name: attribute(item) for item in items}
    print("| where | " + " | ".join(item.name for item in items) + " |")
    print("|---|" + "--:|" * len(items))
    for each in CATEGORIES:
        cells = []
        for item in items:
            totals = attributed[item.name][0]
            busy = sum(totals.values()) - totals[IDLE]
            share = "" if each == IDLE else f" ({totals[each] / busy:.0%})"
            cells.append(f"{totals[each] / item.calls * 1e6:,.1f}{share}")
        print(f"| {each} | " + " | ".join(cells) + " |")
    cells = []
    for item in items:
        totals = attributed[item.name][0]
        cells.append(
            f"{item.wall / item.calls * 1e6:,.1f} ({(sum(totals.values()) - totals[IDLE]) / item.calls * 1e6:,.1f} busy)"
        )
    print("| wall per call, under cProfile (busy) | " + " | ".join(cells) + " |")

    for item in items:
        if item.name not in top_for:
            continue
        stats = attributed[item.name][1]
        rows = [
            row
            for row in sorted(stats.stats.items(), key=lambda row: row[1][2], reverse=True)  # type: ignore[attr-defined]
            if category(row[0][0], row[0][2]) != IDLE
        ][:top]
        print(f"\nTop {top} functions of `{item.name}` by self time (a coroutine counts one call per resume):\n")
        print("| self us/call | cum us/call | calls/call | where | function |")
        print("|--:|--:|--:|---|---|")
        for (file, line, name), (_, calls, tottime, cumtime, _) in rows:
            short = file.split("site-packages/")[-1].split("/src/")[-1].split("/lib/python3.13/")[-1]
            print(
                f"| {tottime / item.calls * 1e6:,.1f} | {cumtime / item.calls * 1e6:,.1f} | "
                f"{calls / item.calls:.1f} | {category(file, name)} | `{short}:{line}({name.strip('<>')})` |"
            )


# --------------------------------------------------------------------------------------------------------------------
# Pure costs
# --------------------------------------------------------------------------------------------------------------------


def pure_costs(content: str, instances: int) -> None:
    print("\n### 7. Pure costs, one thread, no I/O\n")
    now = int(time.time() * 1000)
    query = ConfigQueryRequest(data_id="bench", group=DEFAULT_GROUP, tenant="", request_id="12345")
    answer = ConfigQueryResponse(
        content=content, md5=_md5(content), content_type="yaml", last_modified=now, request_id="12345"
    )
    hosts = wire_hosts(instances)
    info = wire_info(hosts, now)
    push = wire.NotifySubscriberRequest(
        namespace="public", service_name=SERVICE, group_name=DEFAULT_GROUP, service_info=info
    )
    headers = {"notify": "false", "accessToken": "e" * 230}
    key = ServiceKey(service=SERVICE, group=DEFAULT_GROUP)
    model = subscriptions.service_info(key, info)
    draft = {"data_id": "bench", "group": DEFAULT_GROUP, "content": content, "type": None}

    payloads = {
        name: encode(message, headers, "192.168.1.2")
        for name, message in (
            ("ConfigQueryRequest", query),
            ("ConfigQueryResponse", answer),
            (f"NotifySubscriberRequest x{instances}", push),
        )
    }
    bodies = {
        name: msgspec.json.encode(message)
        for name, message in (
            ("ConfigQueryRequest", query),
            ("ConfigQueryResponse", answer),
            (f"NotifySubscriberRequest x{instances}", push),
        )
    }
    messages = {
        "ConfigQueryRequest": query,
        "ConfigQueryResponse": answer,
        f"NotifySubscriberRequest x{instances}": push,
    }
    cases: list[tuple[str, str, Callable[[], object]]] = []
    for name, message in messages.items():
        cases += [
            (
                f"protocol.encode({name})",
                f"{len(payloads[name])} B payload",
                lambda m=message: encode(m, headers, "192.168.1.2"),
            ),
            (f"protocol.decode({name})", "", lambda d=payloads[name]: decode(d)),
            (
                "  of which decode_payload (protobuf parse)",
                f"{len(bodies[name])} B JSON body",
                lambda d=payloads[name]: decode_payload(d),
            ),
            (
                "  of which msgspec.json.decode(body)",
                "",
                lambda b=bodies[name], m=message: msgspec.json.decode(b, type=type(m)),
            ),
            (
                "  of which encode_payload (protobuf build+serialize)",
                "",
                lambda b=bodies[name]: encode_payload("T", b, headers, "192.168.1.2"),
            ),
            ("  of which msgspec.json.encode(message)", "", lambda m=message: msgspec.json.encode(m)),
        ]
    cases += [
        (
            "build ConfigQueryRequest + Resource",
            "",
            lambda: (
                ConfigQueryRequest(data_id="bench", group=DEFAULT_GROUP, tenant=""),
                Resource(module="config", namespace="", group=DEFAULT_GROUP, name="bench"),
            ),
        ),
        ("msgspec.convert dict -> ConfigKey (get)", "regex check", lambda: config_client._key("bench", DEFAULT_GROUP)),
        (
            "msgspec.convert dict -> ConfigDraft (publish)",
            "regex over content",
            lambda: msgspec.convert(draft, ConfigDraft),
        ),
        (
            "msgspec.convert dict -> _Selection (naming)",
            "",
            lambda: naming_client._selection(SERVICE, DEFAULT_GROUP, ()),
        ),
        (
            f"service_info: wire ServiceInfo -> model, {instances} instances",
            "per query/push",
            lambda: subscriptions.service_info(key, info),
        ),
        (
            f"subscriptions.select, {instances} instances",
            "per list_instances",
            lambda: subscriptions.select(model, (), where=None, healthy_only=False),
        ),
        (f"ServiceInfo.select_one, {instances} instances", "weighted random", lambda: model.select_one()),
    ]
    print("| operation | note | median ns | min ns |")
    print("|---|---|--:|--:|")
    for label, note, fn in cases:
        number = max(1, int(0.05 / max(min(timeit.repeat(fn, number=20, repeat=3)) / 20, 1e-9)))
        times = [t / number for t in timeit.repeat(fn, number=number, repeat=9)]
        print(f"| {label} | {note} | {statistics.median(times) * 1e9:,.0f} | {min(times) * 1e9:,.0f} |")


# --------------------------------------------------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------------------------------------------------


def sync_section(target: Target, cfg: Config, results: Results, content: str) -> None:
    """SyncConfigClient.get on the main thread, which is where the blocking API is used."""
    section = "6. Blocking API: SyncConfigClient.get vs ConfigClient.get"
    reference = next(
        row.run for row in results.rows if row.target == target.name and row.label == "L4 ConfigClient.get"
    )
    with SyncConfigClient(**target.args()) as client:
        client.publish("bench", content, type="yaml")
        run = measure_blocking(lambda: client.get("bench"), cfg, cfg.iterations)
        results.add(section, target.name, "ConfigClient.get, async (from table 1)", reference)
        results.add(section, target.name, "SyncConfigClient.get, one thread", run, ref=reference, ref_name="async get")

        # The same call from 8 threads at once; the portal runs them all on its one event loop.
        threads = 8
        latencies: list[int] = []

        def work(_: int) -> None:
            for _ in range(cfg.iterations // threads):
                start = time.perf_counter_ns()
                client.get("bench")
                latencies.append(time.perf_counter_ns() - start)

        with ThreadPoolExecutor(threads) as pool:
            list(pool.map(work, range(threads)))
            latencies.clear()
            wall, cpu = time.perf_counter(), time.process_time()
            list(pool.map(work, range(threads)))
        threaded = Run(latencies=latencies, wall=time.perf_counter() - wall, cpu=time.process_time() - cpu)
        threaded.round_medians = [statistics.median(latencies)]
    results.add(section, target.name, f"SyncConfigClient.get, {threads} threads", threaded)


def machine(loop: str) -> None:
    cpu = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True, check=False)
    print("## Machine\n")
    print(f"- {platform.platform()}, {platform.machine()}, {cpu.stdout.strip() or platform.processor()}")
    print(f"- Python {platform.python_version()} ({platform.python_implementation()}), event loop: {loop}")
    libraries = ("grpcio", "protobuf", "msgspec", "anyio", "httpx", "asyncnacos")
    print("- " + ", ".join(f"{name} {version(name)}" for name in libraries))
    print(f"- {time.strftime('%Y-%m-%d %H:%M')}, run on an otherwise idle machine; no CPU pinning or frequency control")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--server", help="HOST:PORT of a real Nacos 3.x server (the HTTP port), for the `real` target")
    parser.add_argument("--iterations", type=int, default=2000, help="operations per round and measurement")
    parser.add_argument("--rounds", type=int, default=7, help="rounds per measurement; their samples are pooled")
    parser.add_argument("--warmup", type=int, default=300, help="operations before the first round")
    parser.add_argument(
        "--push", type=int, default=300, help="pushes per measurement on the fake; 1/10 on a real server"
    )
    parser.add_argument(
        "--instances", type=int, default=100, help="instances of the service of the naming measurements"
    )
    parser.add_argument("--content-bytes", type=int, default=1024, help="size of the configuration content")
    parser.add_argument("--profile-top", type=int, default=15)
    parser.add_argument("--quick", action="store_true", help="a smoke run with a few iterations")
    parser.add_argument("--serve", choices=("fake", "null"), help=argparse.SUPPRESS)
    parser.add_argument(
        "--loop", choices=("asyncio", "uvloop"), default="asyncio", help="uvloop needs `uv run --with uvloop`"
    )
    args = parser.parse_args()
    content = ("key: value  # a typical line of yaml configuration\n" * 100)[: args.content_bytes]
    if args.serve:
        serve(args.serve, content, args.instances)
        return

    if args.quick:
        args.iterations, args.rounds, args.warmup, args.push = 200, 2, 50, 20
    cfg = Config(args.iterations, args.rounds, args.warmup, args.push)
    logging.disable(logging.CRITICAL)
    machine(args.loop)
    print(
        f"\nEach measurement: {cfg.warmup} warm-up operations, then {cfg.rounds} rounds of {cfg.iterations} "
        f"(slow operations on a real server: a tenth); samples of all rounds pooled. Content {len(content)} B, "
        f"{args.instances} instances, {CONCURRENCY} tasks for concurrent runs."
    )
    pure = io.StringIO()
    with redirect_stdout(pure):
        pure_costs(content, args.instances)
    profiled: list[Profiled] = []
    results = Results()
    fake_child, fake_port = spawn("fake", args)
    null_child, null_port = spawn("null", args)
    remote = Target("fake-proc", [f"127.0.0.1:{fake_port}"], GRPC_OFFSET, http=InstantLogin())
    real = None
    if args.server:
        ensure_admin(args.server)
        real = Target("real", [args.server], GRPC_OFFSET, real=True, password=PASSWORD)
    if args.loop == "uvloop":
        import uvloop

        loop_factory = uvloop.new_event_loop
    else:
        loop_factory = asyncio.SelectorEventLoop

    async def run_async() -> None:
        async with FakeNacos() as fake:
            store = install_handlers(fake, content, args.instances)
            local = Target("fake", [str(fake.address)], GRPC_OFFSET, fake=fake, http=InstantLogin(), state=store)
            await run_target(local, cfg, results, content, args.instances)
        await null_floor(cfg, results, content, null_port)
        await run_target(remote, cfg, results, content, args.instances)
        if real is not None:
            await run_target(real, cfg, results, content, args.instances)
        profiled.extend(await profile_section(remote, cfg, content))

    try:
        with asyncio.Runner(loop_factory=loop_factory) as runner:
            runner.run(run_async())
        blocking_floor(null_port, cfg, results)
        with SyncConfigClient(**remote.args()) as client:
            client.publish("bench", content, type="yaml")
            profiled_sync = profile_blocking("SyncConfigClient.get", lambda: client.get("bench"), cfg)
        for target in (remote, real):
            if target is not None:
                sync_section(target, cfg, results, content)
    finally:
        for child in (fake_child, null_child):
            assert child.stdin is not None
            child.stdin.close()
            child.wait(timeout=10)
    results.print()
    print(pure.getvalue())
    report_profiles(
        f"8. cProfile of the hot paths against fake-proc, one task, {cfg.iterations} calls each",
        [*profiled, profiled_sync],
        args.profile_top,
        ("ConfigClient.get", "try_lock + release", "list_instances, not followed", "SyncConfigClient.get"),
    )


if __name__ == "__main__":
    main()
