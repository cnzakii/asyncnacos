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

asyncnacos talks to Nacos 2.x and 3.x servers over the Nacos gRPC protocol. It
reads, publishes and watches configuration, registers and discovers service
instances, and holds distributed locks, with a blocking API for code that does
not run an event loop.

> asyncnacos is currently alpha software. Its public API may change before the
> first stable release.

## Why asyncnacos

The official [nacos-sdk-python](https://github.com/nacos-group/nacos-sdk-python)
follows the design of the Java client: you create a service, register
callbacks, and pair every start with a stop, such as `add_listener()` with
`remove_listener()`, `subscribe()` with `unsubscribe()` and the service with
`shutdown()`.

asyncnacos follows the shape of async Python instead. What you open is a block,
and what the server pushes is a loop:

```python
async with config.watch("app.yaml") as values:
    async for item in values:
        reload(item)
```

Leaving a block undoes what it did, whether it ends normally, by an exception
or by cancellation, and errors reach your code rather than a callback's log.

## Installation

```console
python -m pip install asyncnacos
```

Or add it to a [uv](https://docs.astral.sh/uv/) project:

```console
uv add asyncnacos
```

asyncnacos supports CPython 3.11 through 3.14 on Linux, macOS and Windows.

## Compatibility

|                                                | Nacos 2.3 – 2.5 | Nacos 3.0 – 3.2 | Nacos 3.3 |
| ---------------------------------------------- | :-------------: | :-------------: | :-------: |
| Configuration: read, publish, watch, filters   |       ✅        |       ✅        |    ✅     |
| Service discovery: register, subscribe, select |       ✅        |       ✅        |    ✅     |
| Fuzzy watch                                    |       —         |       ✅        |    ✅     |
| Distributed locks                              |       —         |       —¹        |    ✅     |
| AI registry (MCP, A2A)                         |       —²        |       —²        |    —²     |

CI tests the newest release of Nacos 2.3, 2.5 and each 3.x line.

¹ Before 3.3 the server cannot renew a lock or check its owner; asyncnacos
raises `UnsupportedError` there.
² Not supported: the AI APIs of Nacos still change from release to release.

## Examples

### Configuration

```python
from asyncnacos import PasswordAuth
from asyncnacos.config import ConfigClient

async with ConfigClient(servers=["127.0.0.1:8848"], auth=PasswordAuth("nacos", "secret")) as config:
    item = await config.get("app.yaml")  # a ConfigItem, or None if it does not exist
    await config.publish("app.yaml", "debug: false", type="yaml")

    async with config.watch("app.yaml") as values:
        async for item in values:  # the current value, then each change; None once removed
            print(item)
```

### Service discovery

```python
from asyncnacos.naming import Instance, NamingClient

async with NamingClient(servers=["127.0.0.1:8848"]) as naming:
    # Registered while the block runs, deregistered when it ends.
    async with naming.register("orders", Instance(ip="10.0.0.5", port=8080)):
        instance = await naming.select_one("payments")  # weighted random among healthy instances

        async with naming.subscribe("payments") as updates:
            async for service in updates:
                print([(i.ip, i.port) for i in service.instances])
```

### Distributed locks

```python
from asyncnacos.lock import LockClient

async with LockClient(servers=["127.0.0.1:8848"]) as locks:
    async with locks.lock("daily-report"):
        await build_report()  # renewed while it runs; cancelled if the lock is lost
```

### Blocking code

```python
from asyncnacos.sync import SyncConfigClient

with SyncConfigClient(servers=["127.0.0.1:8848"]) as config:
    item = config.get("app.yaml")
```

The docstrings of `ConfigClient`, `NamingClient`, `LockClient` and
`asyncnacos.ClientArgs` describe every option: namespaces, TLS, access keys, address
servers, local snapshots and failover files.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues as described in
[SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
