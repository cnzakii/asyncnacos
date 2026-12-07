# Benchmarks

`overhead.py` measures how much of the time of an asyncnacos call is asyncnacos itself, and how much is grpc,
protobuf, msgspec, the event loop, the network and the server. It is a tool for finding out where time goes, not a
test: nothing checks its numbers.

```console
uv run python benchmarks/overhead.py
uv run python benchmarks/overhead.py --server 127.0.0.1:8848
```

It prints Markdown tables and takes about ten minutes with a real server; `--quick` runs a smoke test of a minute. It needs nothing
beyond the dependencies of the project and the fakes in `tests/support`.

## Servers

Every measurement runs against each server that is available:

- `fake`: the `FakeNacos` of `tests/support` inside the benchmark process, on the event loop of the client. There is
  no network, but the Python of the fake runs on the same loop and shares the CPU, so the numbers contain its cost.
- `fake-proc`: the same `FakeNacos` in a process of its own. The client process then holds only the client, so its CPU
  time is the cost of the client and of grpc.
- `real`: a Nacos 3.x server, given with `--server HOST:PORT` (the HTTP port). It needs the lock service of 3.3 for
  the lock rows and sets the administrator password of a fresh server as `tests/integration/conftest.py` does.
  Start one as CONTRIBUTING.md says; with other host ports, for example:

  ```console
  NACOS_PORT=18848 NACOS_GRPC_PORT=19848 docker compose -f tests/integration/compose.yaml up -d --wait nacos3
  uv run python benchmarks/overhead.py --server 127.0.0.1:18848
  NACOS_PORT=18848 NACOS_GRPC_PORT=19848 docker compose -f tests/integration/compose.yaml down -v
  ```

  Mind where the server runs: a server in a Docker VM adds the VM boundary to every call.

A `null server`, which answers bytes without looking at the request, gives the floor of grpc.aio itself, once in the
benchmark process and once in a process of its own.

## Hygiene

Each measurement runs a warm-up, then `--rounds` rounds of `--iterations` operations, with a garbage collection
before each round. All the samples of the rounds are pooled for the median and the 99th percentile; `spread` is the
range of the medians of the rounds relative to their median, which says how much to trust the median. Slow
operations on a real server (publish, locks) run a tenth of the iterations. Leave the machine idle while it runs;
there is no CPU pinning or frequency control, and the table names the machine only by what Python can ask it.
Compare runs on the same machine, never across machines.

## The columns

- `median us`, `p99 us`: the latency of one operation, in microseconds. With 100 tasks the latency of each call
  includes its wait in the queue of the single event loop, so it is about 100 times the cost of a call; read the
  throughput instead.
- `ops/s`: operations per second of wall time.
- `cpu us/op`: CPU time of the whole process per operation, all threads, grpc's included. On `fake-proc` and `real`
  that is the client alone; on `fake` it includes the fake server. `-` where it was not measured.
- `above ref`: the share of the time that is not the reference's, that is, what the code above the reference adds.
  `L0` is the floor of the operation. For latency it is `1 - reference / row`; with 100 tasks it is
  `1 - throughput / reference throughput`.
- `cpu above ref`: the same share of the CPU time per operation. Read it with 100 tasks against `fake-proc`, where
  the Python server is the bottleneck and the throughput of the floor and of the client are alike: the client
  process still spends more CPU per call than the floor does.

## The sections

1. **Get and publish.** A ladder, each step adding one layer of the client to the one before:
   `L0` is the **floor**: the request pre-encoded once and sent on the connection of the client, with the response
   bytes ignored; no code of asyncnacos runs per call. `L1` adds `encode` and `decode`; `L2` is
   `Connection.request`; `L3` is `Rpc.request` with its retry loop, signer and response check; `L4` is
   `ConfigClient.get` itself. The floor is the least any client over grpc.aio could do against that server. Publish
   has the floor and the client only.
1b. **The floor of grpc.aio itself**, against a server that does no work, and the same with the blocking `grpc`
   API, one thread and eight.
2. **Naming.** `list_instances` and `select_one` on a service that is not followed, which asks the server, and on one
   that a `subscribe` block follows, which must not touch the network; the benchmark makes `Rpc.request` raise to be
   sure. The service has `--instances` instances.
3. **Push latency**: from the change on the server to the value that `config.watch` or `naming.subscribe` yields. On
   `fake`, the server pushes at once; on `real`, a second client changes the data, so the figure includes the
   publish call, and the delay that the server puts before a naming push.
4. **Locks**: `try_lock` and its release, with and without renewal, against two bare calls.
5. **Open and close** of a `ConfigClient`, and its two parts: the login (`PasswordAuth`, HTTP) and the gRPC
   connection with its handshake. The fakes answer the login from memory, so only a real server has a real login.
6. **Blocking API**: `SyncConfigClient.get` on the main thread, against `ConfigClient.get` of table 1, and from
   eight threads. It runs against `fake-proc` and `real`, because a blocking main thread cannot share a loop with a
   server.
7. **Pure costs**: `asyncnacos.protocol` `encode` and `decode` of typical messages and of their parts (protobuf and
   msgspec), the conversions of msgspec on the request path, and the work on a service of `--instances` instances.
   Single thread, no I/O, `timeit` with the median and the minimum of nine repeats.
8. **cProfile** of the hot paths against `fake-proc`, so that only the client is in the profile. The self time of each
   function is attributed to where it lives. cProfile inflates Python code, which it hooks call by call, and cannot
   see inside C: the C core of grpc, upb and msgspec are charged to the Python function that calls them (grpc to
   `grpc/aio`, upb to `protocol/payload.py`). The table therefore says where the time of Python goes, and the
   ladder of table 1, which needs no profiler, says how much the client costs.

## Options

`--iterations`, `--rounds`, `--warmup`, `--push`, `--instances`, `--content-bytes` size the run; `--loop uvloop`
replaces the event loop, which needs `uv run --with uvloop`, as uvloop is not a dependency.

The script reaches into private attributes of the clients (`_open`, `_current`, `_unary`) to build the floors. A
refactor of the clients can break it; fix the script then, not the clients.
