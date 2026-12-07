# asyncnacos Repository Guidance

Read [CONTRIBUTING.md](CONTRIBUTING.md) first: its setup, checks, code
conventions and test rules apply to every change. This file adds what an
agent needs beyond them.

## Product Boundary

- `asyncnacos` is a standalone async client for Nacos 2.x and 3.x servers:
  configuration (`config`), service discovery (`naming`) and distributed locks
  (`lock`), with a blocking API in `sync`. It knows nothing of any framework
  that uses it.
- Service calls go over the Nacos gRPC protocol. HTTP is used only for login
  and the address server, never as a second transport for the same calls.
- Out of scope: the Nacos 1.x HTTP protocol, the AI module (MCP, A2A, prompts,
  skills), the 3.x maintainer and admin API, metrics, and writing log files.
- Supported servers: Nacos 2.3.2 and later 2.x releases, and 3.0.3 and later;
  distributed locks need 3.3. CI tests the releases listed in
  `.github/workflows/ci.yml`.

## Design Rules

- Whatever holds state on the server or runs in the background belongs to an
  `async with` block, either its own or the client's, and leaving the block
  undoes it, normally or not. What belongs to the client's block, such as a
  lease that `acquire` returns, is undone earlier by an explicit call. Pushes
  are read with `async for`, never through callbacks.
- Nothing degrades silently: a rejected request or a lost lock reaches the
  caller as an exception from the exceptions module. Background work that
  retries, such as reconnecting or renewing a login, logs its failures and
  says when it recovers; what it cannot recover from still raises.
- Whether the server supports a feature comes from the abilities it declares at
  connection, never from its version number. Where the abilities cannot tell,
  document the requirement instead of probing the version.
- Extension points are objects passed to a client, typed by a Protocol, not
  registries or configuration strings.
- The blocking API in `sync` wraps the async clients; it adds no behavior of
  its own beyond what blocking calls need.

## Reference Sources

- Official Nacos at its latest release, the server and its official clients,
  is the authority for protocol and behavior. In the `alibaba/nacos` source:
  `api/src/main/proto/nacos_grpc_service.proto`, the request and response
  classes under `api/src/main/java/com/alibaba/nacos/api/**/remote`,
  `common/src/main/java/com/alibaba/nacos/common/remote/client`, `client` and
  `client-basic` for the services and authentication, and the server modules
  for what the server does. Cite a file as `alibaba/nacos@<tag>:<path>:<line>`.
- Behavior a real server shows outranks what its source suggests; confirm it
  against the servers of `tests/integration/compose.yaml`.
- `nacos-sdk-python` is observed practice and a list of defects to avoid, not
  a reference.

## Working Rules

- Read the affected implementation, its callers, tests and exports before
  editing. Establish the requested outcome and its non-goals before adding
  files or abstractions.
- Stop and ask before changing the public API, package boundaries, wire
  behavior or dependencies.
- A public contract changes in its runtime code, exports, docstrings, tests
  and changelog together.
- Run the checks of CONTRIBUTING.md on what you touch, and report exactly
  which ran and their results. Never claim that a check passed without running
  it.
- Keep generated output, local environments, editor state, temporary reports
  and personal instructions out of version control.
