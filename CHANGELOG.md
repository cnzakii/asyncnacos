# Changelog

User-visible changes to asyncnacos are recorded here.

## [0.2.0] - 2026-12-23

### Added

- `McpRegistryClient` in `asyncnacos.ai`, with `SyncMcpRegistryClient` in
  `asyncnacos.sync`, for the MCP registry of Nacos 3: publish the definition of
  an MCP server, keep the address of a process registered, and read or follow
  an MCP server and its addresses.
- `PromptClient` in `asyncnacos.ai`, with `SyncPromptClient`, to read and follow
  the prompts of the Prompt registry of Nacos 3.2 or later.

### Changed

- A request that the server has no handler for (error code 302) raises
  `UnsupportedError` instead of `ServerError`.

## [0.1.1] - 2026-12-12

### Fixed

- A configuration read that the server answers with error code 400 (being
  written) is retried with the backoff; at the timeout, `get` returns the
  snapshot or raises `UnavailableError`.
- "Recovered from the failures to ..." is logged once every failed key has been
  answered.
- A lease with `renew=False` is lost once its TTL has run out on the clock.
- An acquisition without a wait whose time runs out before it is sent says so.
- On Windows, a blocking client that closes keeps the gRPC calls of the process
  working.
- A release that the server keeps refusing is given up with the refusal in its
  warning.

## [0.1.0] - 2026-12-11

### Added

- First release: `ConfigClient`, `NamingClient` and `LockClient` for Nacos 2.3
  to 3.3 (locks need 3.3), with blocking clients in `asyncnacos.sync`, on
  CPython 3.11 to 3.14.
