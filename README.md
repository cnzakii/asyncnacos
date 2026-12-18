<h1 align="center">asyncnacos</h1>

<p align="center">
  <strong>An async-first Python client for <a href="https://nacos.io">Nacos</a>: configuration, service discovery and distributed locks.</strong>
</p>

<p align="center">
  <a href="https://github.com/cnzakii/asyncnacos/actions/workflows/ci.yml"><img src="https://github.com/cnzakii/asyncnacos/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://codecov.io/gh/cnzakii/asyncnacos"><img src="https://codecov.io/gh/cnzakii/asyncnacos/graph/badge.svg" alt="codecov"></a>
  <a href="https://pypi.org/project/asyncnacos/"><img src="https://img.shields.io/pypi/v/asyncnacos.svg" alt="PyPI"></a>
  <a href="https://pypi.org/project/asyncnacos/"><img src="https://img.shields.io/pypi/pyversions/asyncnacos.svg" alt="Python versions"></a>
  <a href="https://github.com/cnzakii/asyncnacos/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"></a>
</p>

asyncnacos talks to Nacos 2.x and 3.x servers over the Nacos gRPC protocol,
with an async API and a blocking one.

> asyncnacos is currently alpha software. Its public API may change before the
> first stable release.

## Features

- **Pythonic API**: whatever you open is an `async with` block that cleans up
  when it ends, and changes arrive through `async for`. The official
  [nacos-sdk-python](https://github.com/nacos-group/nacos-sdk-python) follows
  the design of the Java client instead.
- **Configuration**: read, publish and remove configurations, with
  compare-and-swap publishing; watch one for changes, or watch which
  configurations match a pattern; encrypt content with filters.
- **Service discovery**: register ephemeral or persistent instances; list
  instances and services; pick one healthy instance by weight; subscribe to
  changes, or watch which services match a pattern.
- **Distributed locks**: wait for a lock or take it only if it is free, for a
  block or until you release it; the client renews the lock while you hold it.
- **Failover**: after a reconnection the client restores its registrations,
  subscriptions and watches. Snapshots answer reads when no server does, and
  failover files override what the server says.
- **Blocking API**: the same clients for code that does not run an event loop.
- **Typed**: typed exceptions, immutable models, and type hints for editors
  and type checkers.

## Installation

```console
python -m pip install asyncnacos
```

Or add it to a [uv](https://docs.astral.sh/uv/) project:

```console
uv add asyncnacos
```

asyncnacos supports CPython 3.11 through 3.14 on Linux, macOS and Windows.

## Quick start

```python
import asyncio

from asyncnacos.config import ConfigClient


async def main() -> None:
    # Connect to Nacos; the client disconnects when the block ends.
    async with ConfigClient(servers=["127.0.0.1:8848"]) as config:
        # Follow app.yaml: the loop gets its current content first,
        # then the new content after each change.
        async with config.watch("app.yaml") as changes:
            async for item in changes:
                if item is None:
                    print("app.yaml does not exist yet")
                else:
                    print("apply the new settings:", item.content)


asyncio.run(main())
```

Each service has its client: `ConfigClient` in `asyncnacos.config`,
`NamingClient` in `asyncnacos.naming` and `LockClient` in `asyncnacos.lock`.
A client connects when its `async with` block starts and disconnects when the
block ends. The examples below run inside such a block.

## Compatibility

|                                                | Nacos 2.3 – 2.5 | Nacos 3.0 – 3.2 | Nacos 3.3 |
| ---------------------------------------------- | :-------------: | :-------------: | :-------: |
| Configuration: read, publish, watch, filters   |       ✅        |       ✅        |    ✅     |
| Service discovery: register, subscribe, select |       ✅        |       ✅        |    ✅     |
| Fuzzy watch                                    |       —         |       ✅        |    ✅     |
| Distributed locks                              |       —         |       —¹        |    ✅     |
| AI registry (MCP, A2A)                         |       —²        |       —²        |    —²     |

CI tests the newest release of Nacos 2.3, 2.5 and each 3.x line.

¹ Nacos 3.0 – 3.2 lack the lock type of 3.3 and refuse it with `ServerError`;
Nacos 2 has no locks and raises `UnsupportedError`.
² Not supported: the AI APIs of Nacos still change from release to release.

## Connecting

All clients take the same arguments to reach the servers, which
`asyncnacos.ConnectionArgs` describes. `ConfigClient` and `NamingClient` also
take `namespace` and `storage` (see `asyncnacos.ClientArgs`). `LockClient`
takes neither, since the server names locks by their key alone, across
namespaces. Creating a client only checks the arguments; nothing connects until
the client is entered.

```python
import os

from asyncnacos import TLS, PasswordAuth
from asyncnacos.config import ConfigClient

config = ConfigClient(
    servers=["nacos-1:8848", "nacos-2:8848"],
    namespace="staging",
    auth=PasswordAuth("nacos", os.environ["NACOS_PASSWORD"]),
    tls=TLS(ca="ca.pem"),
    timeout=5.0,
)
```

- `servers` lists the `host:port` HTTP addresses of the servers, port 8848 by
  default. The client reaches gRPC on that port plus 1000, or plus
  `grpc_port_offset`. Pass an `AddressServer` instead to read the list from an
  address server.
- `namespace` is the namespace id of the configurations or services; leave it
  out for the public one.
- `auth` takes `PasswordAuth` for a Nacos user, which logs in and renews its
  token, or `AccessKeyAuth` for an access key pair that signs each request.
- `tls` enables TLS on gRPC, with the CA, client certificate and key you give.
  It does not apply to an `AddressServer`; for one behind a private CA, pass
  `http=HttpxTransport(tls=TLS(ca="ca.pem"))` to the `AddressServer`.

## Configuration

### Read, publish and remove

```python
from asyncnacos import ConflictError

item = await config.get("app.yaml", group="DEFAULT_GROUP")  # None if it does not exist
if item is not None:
    print(item.content, item.type, item.md5)

await config.publish("app.yaml", "debug: true", type="yaml")

# Compare and swap: publish only if the content still has the MD5 that was read.
item = await config.get("app.yaml")
try:
    await config.publish("app.yaml", "debug: false", type="yaml", cas_md5=item.md5)
except ConflictError:
    print("someone changed it first")

await config.remove("app.yaml")
```

The server may acknowledge a publish some tens to hundreds of milliseconds
before a read sees it. If the connection fails during a publish with
`cas_md5`, it raises `UnansweredError` instead of sending it again, because the
server may have written it; read the configuration to find out.

### Watch

```python
async with config.watch("app.yaml") as values:
    async for item in values:
        if item is None:
            print("removed")
        else:
            reload(item.content)
```

The iterator yields the current value first, then the latest value after each
change. A timeout around `anext` cancels only that wait, and the watch goes on;
the same holds for `subscribe` and `fuzzy_watch`. To follow several
configurations, open each watch in a task of its own, such as in an
`asyncio.TaskGroup`.

### Fuzzy watch

Follow which configurations match a pattern, such as `prefix*`, `*suffix` or
`*infix*`. It needs Nacos 3.

```python
async with config.fuzzy_watch("app-*", group_pattern="DEFAULT_GROUP") as events:
    async for event in events:
        print(event.kind, event.key.data_id)  # "added" or "removed"
```

### Encrypt content

A filter changes content on its way to and from the server. It is any object
with `on_publish` and `on_read`. The client applies its filters in order on a
publish and in reverse order on a read.

```python
import msgspec
from cryptography.fernet import Fernet

from asyncnacos.config import ConfigClient, ConfigDraft, ConfigItem


class Encrypt:
    def __init__(self, key: bytes) -> None:
        self._fernet = Fernet(key)

    def on_publish(self, draft: ConfigDraft) -> ConfigDraft:
        encrypted = self._fernet.encrypt(draft.content.encode()).decode()
        return msgspec.structs.replace(draft, content=encrypted)

    def on_read(self, item: ConfigItem) -> ConfigItem:
        decrypted = self._fernet.decrypt(item.content).decode()
        return msgspec.structs.replace(item, content=decrypted)


config = ConfigClient(servers=["127.0.0.1:8848"], filters=[Encrypt(key)])
```

## Service discovery

### Register

```python
from asyncnacos.naming import Instance, NamingClient

async with NamingClient(servers=["127.0.0.1:8848"]) as naming:
    instance = Instance(ip="10.0.0.5", port=8080, metadata={"version": "1.4"})
    # Other services can find this instance while serve() runs;
    # it is deregistered when the block ends, even on an error.
    async with naming.register("orders", instance):
        await serve()
```

The instance is ephemeral: the client registers it again after a
reconnection, and the server drops it when the client disconnects. A
persistent instance stays until you remove it:

```python
await naming.register_persistent("orders", instance)
await naming.deregister_persistent("orders", instance)
```

### Discover

```python
instances = await naming.list_instances("payments", healthy_only=True)

# One healthy instance, picked at random by weight.
instance = await naming.select_one(
    "payments",
    clusters=["hangzhou"],
    where=lambda i: i.metadata.get("version") == "1.4",
)
if instance is not None:
    url = f"http://{instance.ip}:{instance.port}"

page = await naming.list_services(page=1, size=100)
print(page.total, page.items)
```

Each call asks the server, unless a `subscribe` block follows the service.

### Subscribe

```python
async with naming.subscribe("payments") as updates:
    async for service in updates:
        print([(i.ip, i.port) for i in service.instances])
```

The iterator yields the current instances first, then the new list after each
change. While a `subscribe` block follows a service, `list_instances` and
`select_one` read what it holds without asking the server, which suits a hot
path. `naming.fuzzy_watch("orders-*")` follows which services match a pattern,
as for configuration.

## Distributed locks

Locks need Nacos 3.3. They are of its non-reentrant type, as those of
`getNonReentrantLock()` in the Java client, so the two exclude each other on
the same key.

```python
from asyncnacos.lock import LockClient

async with LockClient(servers=["127.0.0.1:8848"]) as locks:
    # Waits while another owner holds the lock, for at most 10 seconds;
    # TimeoutError if it is still taken. The timeout never limits the block.
    async with locks.lock("daily-report", ttl=30, timeout=10):
        await build_report()

    # Does not wait: the lease is None if the lock is taken.
    lease = await locks.try_acquire("daily-report")
    if lease is None:
        print("another worker is on it")
    else:
        try:
            await build_report()
        finally:
            await lease.release()
```

While the block runs, the client renews the lock. If the lock is lost, as when
the connection drops, the body is cancelled at its next `await` and the block
raises `LockLostError`. Nacos gives no fencing token, so a write that two
holders must never both make needs a version check of its own.

When holding the lock does not fit one block, acquire a lease and release it
yourself. The client renews it in the background until then:

```python
lease = await locks.acquire("leader", ttl=30, timeout=10)  # or try_acquire
try:
    while lease.held:
        await lead_for_a_while()
finally:
    await lease.release()  # LockLostError if the lock was lost meanwhile
```

Nothing is cancelled when such a lease is lost: `lease.held` turns false, so
check it before each step that needs the lock. The blocking API cannot cancel
a body either, so check `lease.held` in its `with locks.lock(...)` blocks too.

## Local snapshots and failover

```python
from asyncnacos import FileStorage

config = ConfigClient(servers=["127.0.0.1:8848"], storage=FileStorage("/var/lib/app/nacos"))
```

With storage, the client saves what it reads under `snapshot/` and returns it
when no server answers. Files that an operator writes under `failover/` take
precedence over the server: for example
`failover/public/config/DEFAULT_GROUP/app.yaml` for a configuration, or
`failover/public/naming/DEFAULT_GROUP/orders.json` for a service. Pass your
own `Storage` to keep the data elsewhere.

## Errors

Invalid arguments, such as a name that Nacos would refuse, raise `ValueError`
when you call, before anything is sent; no other failure raises it. Calling a
client outside its block raises `RuntimeError`. Everything else derives from
`NacosError`:

| Exception          | Raised when                                                     |
| ------------------ | --------------------------------------------------------------- |
| `UnavailableError` | No server answered within the timeout.                          |
| `UnansweredError`  | A request was sent and got no answer, so the server may have    |
|                    | handled it; an `UnavailableError`.                              |
| `AuthError`        | Login failed, or the server refused the credentials or access.  |
| `ServerError`      | The server answered a request with another failure.             |
| `ConflictError`    | A compare-and-swap publish found other content.                 |
| `LockLostError`    | A lock was lost before its release; a `ConflictError`.          |
| `UnsupportedError` | The server lacks a feature, such as fuzzy watch on Nacos 2.     |
| `ProtocolError`    | The server sent a message the client cannot decode.             |

asyncnacos logs through the `asyncnacos` logger of the `logging` module and
adds no handlers of its own.

## Blocking API

`asyncnacos.sync` has the same clients for code without an event loop. They
take the same arguments, use `with` instead of `async with`, and return plain
iterators.

```python
from asyncnacos.sync import SyncConfigClient, SyncLockClient, SyncNamingClient

with SyncConfigClient(servers=["127.0.0.1:8848"]) as config:
    item = config.get("app.yaml")
    with config.watch("app.yaml") as values:
        for item in values:
            reload(item.content)

with SyncLockClient(servers=["127.0.0.1:8848"]) as locks:
    with locks.lock("daily-report", timeout=10) as lease:
        report = build_report()
        if lease.held:  # a blocking body is not cancelled when the lock is lost
            publish(report)
```

On Windows, run async clients on one event loop that stays open while the
process uses them, not one `asyncio.run` per call: grpc.aio may stop completing
the calls of the whole process after a loop that made calls has closed. The
blocking clients take care of this themselves.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development and testing,
[ARCHITECTURE.md](ARCHITECTURE.md) for the design, and
[RELEASING.md](RELEASING.md) for releases. Report security issues as described
in [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
