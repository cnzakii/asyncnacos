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

### Server state and failures

- A request ends in one of four outcomes, which `Rpc.request` alone tells and
  every caller takes as told: an answer; a refusal, any `NacosError` but
  `UnavailableError`, after which the server holds what it held or says that
  it failed; `UnavailableError` raised as itself, when the server did nothing;
  `UnansweredError`, when the request was sent and its outcome is unknown, so
  that it may still take effect later.
- What the server holds for the client on a connection, such as listens,
  subscriptions, registrations and fuzzy watches, is declared, never sent by
  its owner: the owner changes what it wants of a key and marks the key, and
  the `Reconciler` of `core/reconcile.py` alone sends the requests, one per key
  at a time, on the session it serves. An owner that needs the outcome of its
  change awaits `settled`. `SharedEntries` adds reference counting on top.
- The `Reconciler` holds the one failure policy:

  | Outcome of a sync    | What follows                                      |
  | -------------------- | ------------------------------------------------- |
  | nothing done         | retry with the backoff of the key, without end    |
  | unknown              | the same, and one more sync `RESYNC` seconds on   |
  | refused              | retry for `RESYNC` seconds, then give up, warning |
  | the session ends     | wanted keys due on the next one, others forgotten |

  A key given up is forgotten if it was released, and tried again every
  `RESYNC` seconds if it is wanted. A refusal that a caller awaited is the
  caller's to report. A check that covers several keys, as a batch listen,
  acts on wanted keys alone and releases nothing; when the server refuses it,
  it is split down to the key that the server refuses.
- A call that is not a declaration, such as a publish or the acquisition of a
  lock, tells its caller the outcome as it is. When an unknown outcome may have
  left something on the server, the caller declares that it wants nothing of
  it, and the `Reconciler` takes it back by the same policy; nothing new is
  asked for before that is done or would have expired.
- No code tells failures apart on its own: it takes the outcome that
  `Rpc.request` tells. Besides the `Reconciler`, only these loop on a
  failure: what keeps the client connected, the gRPC transport, the server
  list and the login, each with its backoff; the renewal of a lease, which
  retries every failure with a backoff until its TTL; and the acquisition of
  a lock, which asks again as a new owner after an unknown outcome, without a
  backoff, once the old owner is undone as above. Add no other.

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
