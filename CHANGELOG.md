# Changelog

User-visible changes to asyncnacos are recorded here.

## [Unreleased]

### Fixed

- A release that the server keeps refusing is given up with the refusal in its
  warning even when its last retry comes after its deadline, as on a busy
  machine, rather than with a warning that leaves the refusal out.

## [0.1.0] - 2026-12-11

### Added

- `ConfigClient`: read, publish (with compare-and-swap), remove and watch
  configurations, fuzzy-watch the keys that match a pattern, and process
  content with configuration filters such as encryption.
- `NamingClient`: register ephemeral instances for the duration of a block,
  register persistent instances, list and select instances with a filter and a
  pluggable balancer, subscribe to services, list services and fuzzy-watch
  them.
- `LockClient`: distributed locks that renew themselves while their block runs
  and cancel it when the lock is lost, including when the connection that holds
  it closes; `timeout` limits the wait for a lock, and `renew=False` holds a
  lock for a fixed TTL. `acquire` and `try_acquire` return a lease without a
  block, which the client renews until `Lease.release`; `Lease.held` says
  whether the lock is still held. Locks need Nacos 3.3 or later: Nacos 2
  raises `UnsupportedError`, and Nacos 3.0 to 3.2 refuse them with
  `ServerError`. They exclude the non-reentrant locks of the Java client.
- `asyncnacos.sync`: `SyncConfigClient`, `SyncNamingClient` and
  `SyncLockClient`, blocking clients with the same shape. Ctrl+C during a
  blocking call cancels it and raises `KeyboardInterrupt`.
- `ConnectionArgs`, the arguments every client takes; `ClientArgs` adds
  `namespace` and `storage` for `ConfigClient` and `NamingClient`.
- Username and password or access-key authentication, static server lists or
  an address server, TLS, local snapshots and failover files.
  `PasswordAuth.username` gives the user name, never the password.
- Recovery from a server that does not answer: watches, subscriptions,
  registrations and fuzzy watches are restored after each reconnection. A
  request that fails is retried with a backoff, and one that got no answer or
  was refused is synced once more 3 minutes later, in case the server acted on
  it. One that the server refuses is retried on its own for 3 minutes, then,
  with a warning, every 3 minutes while it is still wanted. A request for a
  lock whose outcome is unknown is undone in the background, so that the lock
  it may have taken is released.
- The iterators of `watch`, `subscribe` and `fuzzy_watch` read as
  `asyncio.Queue.get` does: a wait for the next value that is cancelled, as by
  a timeout around `anext`, loses nothing, and the iteration goes on.
- `UnansweredError`, an `UnavailableError` for a request that was sent and got
  no answer, so that the server may have handled it; `publish` with `cas_md5`
  raises it rather than sending the request again.
- Support for Nacos 2.3 to 2.5 and 3.0 to 3.3 on CPython 3.11 to 3.14.
