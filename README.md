<h1 align="center">asyncnacos</h1>

<p align="center">
  <strong>An async-first Python client for <a href="https://nacos.io">Nacos</a>: configuration, service discovery, distributed locks, and the MCP and Prompt registries.</strong>
</p>

<p align="center">
  <a href="https://github.com/cnzakii/asyncnacos/actions/workflows/ci.yml"><img src="https://github.com/cnzakii/asyncnacos/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://codecov.io/gh/cnzakii/asyncnacos"><img src="https://codecov.io/gh/cnzakii/asyncnacos/graph/badge.svg" alt="codecov"></a>
  <a href="https://pypi.org/project/asyncnacos/"><img src="https://img.shields.io/pypi/v/asyncnacos.svg" alt="PyPI"></a>
  <a href="https://pypi.org/project/asyncnacos/"><img src="https://img.shields.io/pypi/pyversions/asyncnacos.svg" alt="Python versions"></a>
  <a href="https://github.com/cnzakii/asyncnacos/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"></a>
</p>

> asyncnacos is alpha software: its public API may change before 1.0.

## Features

| Service                                 | What you can do                                               |
| --------------------------------------- | ------------------------------------------------------------- |
| [Configuration](#configuration)         | Read, publish, compare and swap, watch, encrypt               |
| [Service discovery](#service-discovery) | Register, list, subscribe, pick a healthy instance            |
| Fuzzy watch                             | Follow the configurations or services that match a pattern    |
| [Distributed locks](#distributed-locks) | Lock a block or hold a lease, with automatic renewal          |
| [MCP registry](#mcp-registry)           | Publish MCP servers, register their addresses, follow changes |
| [Prompt registry](#prompt-registry)     | Read prompts by version or label, follow changes              |

- Built for asyncio: `async with` and `async for`, no callbacks.
- A [blocking API](#blocking-api) with the same clients.
- Automatic reconnection that restores registrations and subscriptions.
- [Local snapshots and failover files](#local-snapshots-and-failover) for when
  Nacos is down.
- Password, access key and TLS support.
- Typed exceptions and full type annotations.
- Tested in CI against real servers, from Nacos 2.3.2 to 3.3.1.

> The official [nacos-sdk-python](https://github.com/nacos-group/nacos-sdk-python)
> feels like Java written in Python, with its builders, parameter objects and
> listeners. It also still has leaks as of 3.2.0.

## Installation

```console
uv add asyncnacos
```

Or with pip:

```console
pip install asyncnacos
```

It runs on CPython 3.11 to 3.14, on Linux, macOS and Windows.

## Quick start

Start a Nacos server for development:

```console
docker run -d --name nacos -e MODE=standalone \
  -p 127.0.0.1:8848:8848 -p 127.0.0.1:9848:9848 nacos/nacos-server:v2.5.5
```

Publish a configuration and watch it:

```python
import asyncio

from asyncnacos.config import ConfigClient


async def main() -> None:
    async with ConfigClient(servers=["127.0.0.1:8848"]) as config:
        await config.publish("app.yaml", "debug: true", type="yaml")

        async with config.watch("app.yaml") as changes:
            async for item in changes:
                if item is not None:
                    print(item.content)


asyncio.run(main())
```

It prints `debug: true`. Edit `app.yaml` in the console at
<http://127.0.0.1:8848/nacos>, and it prints the new content.

## Compatibility

|                                                | Nacos 2.3 – 2.5 | Nacos 3.0 – 3.2 | Nacos 3.3 |
| ---------------------------------------------- | :-------------: | :-------------: | :-------: |
| Configuration: read, publish, watch, filters   |       ✅        |       ✅        |    ✅     |
| Service discovery: register, subscribe, select |       ✅        |       ✅        |    ✅     |
| Fuzzy watch                                    |       —         |       ✅        |    ✅     |
| Distributed locks                              |       —         |       —         |    ✅     |
| MCP registry: publish, register, read, follow  |       —         |       ✅        |    ✅     |
| Prompt registry: read, follow                  |       —         |    3.2 only     |    ✅     |
| Other AI registries (A2A, skills)              |       —         |       —         |    —      |

The oldest supported releases are 2.3.2 and 3.0.3. A feature that the server
lacks raises `UnsupportedError`, except locks on Nacos 3.0 to 3.2, which raise
`ServerError`.

## Connecting

There is one client per service. Each connects when its `async with` block starts
and disconnects when the block ends.

| Client                                 | Import from          |
| -------------------------------------- | -------------------- |
| `ConfigClient`                         | `asyncnacos.config`  |
| `NamingClient` (service discovery)     | `asyncnacos.naming`  |
| `LockClient`                           | `asyncnacos.lock`    |
| `McpRegistryClient` and `PromptClient` | `asyncnacos.ai`      |

They take the same arguments:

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

- `servers`: the HTTP addresses of the servers. gRPC uses the same port plus
  1000, so open both; `grpc_port_offset` changes that. To read the list from an
  address server, pass an `AddressServer`.
- `namespace`: the namespace id. Leave it out for the public one. `LockClient`
  has none, because Nacos shares locks across namespaces.
- `auth`: `PasswordAuth` for a user and password, or `AccessKeyAuth` for an
  access key pair.
- `tls`: turns on TLS for gRPC.

The examples below assume that you are inside the block of a client.

## Configuration

### Read, publish and remove

```python
await config.publish("app.yaml", "debug: true", type="yaml")

item = await config.get("app.yaml")  # None if it does not exist
if item is not None:
    print(item.content)

await config.remove("app.yaml")
```

A read right after a publish may return the old content for a few hundred
milliseconds. The group is `DEFAULT_GROUP` unless you pass `group`.

To avoid overwriting someone else's change, pass the MD5 of what you read:

```python
from asyncnacos import ConflictError

item = await config.get("app.yaml")
if item is not None:
    try:
        await config.publish("app.yaml", "debug: false", type="yaml", cas_md5=item.md5)
    except ConflictError:
        print("someone changed it first")
```

### Watch

```python
async with config.watch("app.yaml") as changes:
    async for item in changes:
        if item is None:
            print("it does not exist")
        else:
            reload(item.content)
```

You get the current value first, then the latest one after each change. To watch
several configurations, run each watch in its own task.

### Fuzzy watch

Find out when configurations that match a pattern appear or disappear. A pattern
looks like `prefix*`, `*suffix` or `*infix*`.

```python
async with config.fuzzy_watch("app-*") as events:
    async for event in events:
        print(event.kind, event.key.data_id)  # "added" or "removed"
```

### Encrypt content

A filter changes content on its way to and from the server. Any object with
`on_publish` and `on_read` will do:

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
from asyncnacos.naming import Instance

instance = Instance(ip="10.0.0.5", port=8080, metadata={"version": "1.4"})
async with naming.register("orders", instance):
    await serve()  # other services can find this instance while the block runs
```

If your process dies, Nacos removes the instance. For one that stays until you
remove it, use `register_persistent` and `deregister_persistent`.

### Discover

```python
# One healthy instance, picked at random by weight.
instance = await naming.select_one("orders")
if instance is not None:
    url = f"http://{instance.ip}:{instance.port}"

# Or all of them.
instances = await naming.list_instances("orders", healthy_only=True)
```

`select_one` also takes `clusters` and a `where` function to narrow the choice.

### Subscribe

```python
async with naming.subscribe("orders") as updates:
    async for service in updates:
        print([(i.ip, i.port) for i in service.instances])
```

You get the current instances first, then the new list after each change.

If you look up a service often, keep a `subscribe` block open for it:
`select_one` and `list_instances` then answer from memory. To follow the names of
services, use `naming.fuzzy_watch("orders-*")`.

## Distributed locks

```python
async with locks.lock("daily-report", timeout=10):  # wait for at most 10 seconds
    await build_report()
```

If the lock is still taken after `timeout`, you get a `TimeoutError`. The client
renews the lock while the block runs. If the lock is lost, for example because
the connection dropped, your code is cancelled at its next `await` and the block
raises `LockLostError`.

To skip the work when someone else holds the lock, use `try_acquire`. It returns
a lease that you release yourself:

```python
lease = await locks.try_acquire("daily-report")
if lease is not None:
    try:
        for page in pages:
            if not lease.held:
                break
            await build(page)
    finally:
        await lease.release()
```

Losing a lease does not cancel your code, so check `lease.held` as you go.
`acquire` returns a lease too, but waits for the lock.

As with any lock that expires, an old holder may still finish a write after it
has lost the lock. If that would do damage, check a version when you write.

These locks and `getNonReentrantLock()` of the Java client exclude each other.

## MCP registry

Nacos can keep a list of your MCP servers: what tools they have, and where they
run. asyncnacos reads and writes that list. To serve MCP or call tools, use an
MCP library; the examples use [FastMCP](https://gofastmcp.com).

```python
from fastmcp import FastMCP

mcp = FastMCP("calculator")


@mcp.tool
def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b
```

### Publish a version

Do this once for each version, for example when you deploy it:

```python
tools = [
    tool.to_mcp_tool().model_dump(mode="json", by_alias=True, exclude_none=True) for tool in await mcp.list_tools()
]
await registry.publish("calculator", version="1.0.0", description="Adds numbers", tools=tools)
```

A published version cannot be changed: publishing it again raises
`ConflictError`. Do not publish from every replica at startup, because Nacos does
not guard against several publishes at once.

### Register an address

Do this in each process that serves the version:

```python
async with registry.register("calculator", "10.0.0.5", 8000, version="1.0.0"):
    await mcp.run_http_async(host="0.0.0.0", port=8000)
```

The address is there while the block runs. It must be an IP, not a host name.

### Find an MCP server

```python
import random

from fastmcp import Client

server = await registry.get("calculator")  # the latest version, or pass version="1.0.0"
if server is None or not server.enabled or not server.endpoints:
    raise LookupError("no calculator is running")

async with Client(random.choice(server.endpoints).url) as client:
    result = await client.call_tool("add", {"a": 1, "b": 2})
```

To follow a server as its addresses change, use `subscribe`. Nacos does not push
these changes, so the client checks every 10 seconds:

```python
async with registry.subscribe("calculator") as updates:
    async for server in updates:
        urls = [endpoint.url for endpoint in server.endpoints] if server else []
```

Good to know:

- A version may contain only letters, digits and `_-.:`, so `1.0.0+build` raises
  `ValueError`. A name may have at most 50 characters.
- On Nacos 3.3, pass `latest=True` to `publish` to make a new version the latest.
  Before 3.3, the version published last is always the latest.
- Nacos 3.3.1 has a bug: `publish` sometimes raises a `ServerError` although it
  worked. The docstring of `publish` has the details.

## Prompt registry

Nacos keeps prompts in versions, with labels such as `prod` that point to one of
them. `PromptClient` reads them:

```python
prompt = await prompts.get("translator", label="prod")  # or version="1.0.0", or neither for the latest
if prompt is not None:
    text = prompt.template.replace("{{text}}", "Hello")
```

`prompt.variables` lists the variables of the template, with their defaults.
Filling them in is up to you.

`subscribe` checks for changes every 10 seconds:

```python
async with prompts.subscribe("translator", label="prod") as updates:
    async for prompt in updates:
        print(prompt.version if prompt else "no such prompt")
```

Good to know:

- If the label does not exist, Nacos returns the latest version without an error.
- Prompts are private to their owner by default. With authentication on, None can
  mean that the account may not read the prompt
  ([alibaba/nacos#16097](https://github.com/alibaba/nacos/issues/16097)).

## Local snapshots and failover

Pass a storage to keep reading while Nacos is down. `ConfigClient` and
`NamingClient` take one:

```python
from asyncnacos import FileStorage

config = ConfigClient(servers=["127.0.0.1:8848"], storage=FileStorage("/var/lib/app/nacos"))
```

The client saves what it reads under `snapshot/`, and returns it when no server
answers.

To override the server by hand, for example in an emergency, write a file under
`failover/`:

| To override     | File                                               | Content                   |
| --------------- | -------------------------------------------------- | ------------------------- |
| A configuration | `failover/public/config/DEFAULT_GROUP/app.yaml`    | The configuration         |
| A service       | `failover/public/naming/DEFAULT_GROUP/orders.json` | A JSON array of instances |

```json
[{"ip": "10.0.0.1", "port": 8080, "weight": 2.0, "metadata": {"zone": "a"}}]
```

To keep the data somewhere else, pass your own `Storage`.

## Errors

An invalid argument raises `ValueError` before anything is sent, and using a
client outside its block raises `RuntimeError`. Everything else is a
`NacosError`:

| Exception          | Meaning                                                               |
| ------------------ | --------------------------------------------------------------------- |
| `UnavailableError` | No server answered in time.                                           |
| `UnansweredError`  | The request was sent, but no answer came. It may have taken effect.   |
| `AuthError`        | The login failed, or the account lacks the permission.                |
| `ConflictError`    | The configuration has changed, or the MCP version exists already.     |
| `LockLostError`    | The lock was lost before you released it.                             |
| `UnsupportedError` | This Nacos release does not have the feature.                         |
| `ServerError`      | The server refused the request for another reason.                    |
| `ProtocolError`    | The server sent something that the client cannot read.                |

`UnansweredError` is an `UnavailableError`, and `LockLostError` is a
`ConflictError`.

Problems in the background, such as a lost connection, are logged to the
`asyncnacos` logger.

## Blocking API

`asyncnacos.sync` has the same clients for code without an event loop:

```python
from asyncnacos.sync import SyncConfigClient

with SyncConfigClient(servers=["127.0.0.1:8848"]) as config:
    with config.watch("app.yaml") as changes:
        for item in changes:
            if item is not None:
                reload(item.content)
```

Blocking code cannot be cancelled when a lock is lost, so check `lease.held`:

```python
with locks.lock("daily-report", timeout=10) as lease:
    report = build_report()
    if lease.held:
        send(report)
```

On Windows, run the async clients in one long-lived event loop, not in one
`asyncio.run` per call: a known problem of gRPC can make later calls hang. The
blocking clients are not affected.

## Contributing

See [CONTRIBUTING.md](https://github.com/cnzakii/asyncnacos/blob/main/CONTRIBUTING.md) for development and testing,
[ARCHITECTURE.md](https://github.com/cnzakii/asyncnacos/blob/main/ARCHITECTURE.md) for the design, and
[RELEASING.md](https://github.com/cnzakii/asyncnacos/blob/main/RELEASING.md) for releases. Report security issues as described
in [SECURITY.md](https://github.com/cnzakii/asyncnacos/blob/main/SECURITY.md).

## License

[MIT](https://github.com/cnzakii/asyncnacos/blob/main/LICENSE)
