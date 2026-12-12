# Changelog

User-visible changes to asyncnacos are recorded here.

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
