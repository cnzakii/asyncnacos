# Changelog

User-visible changes to asyncnacos are recorded here.

## [Unreleased]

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
  whether the lock is still held. Locks need Nacos 3.3 or later and raise
  `UnsupportedError` on older servers.
- `asyncnacos.sync`: `SyncConfigClient`, `SyncNamingClient` and
  `SyncLockClient`, blocking clients with the same shape. Ctrl+C during a
  blocking call cancels it and raises `KeyboardInterrupt`.
- `ConnectionArgs`, the arguments every client takes; `ClientArgs` adds
  `namespace` and `storage` for `ConfigClient` and `NamingClient`.
- Username and password or access-key authentication, static server lists or
  an address server, TLS, local snapshots and failover files.
- Support for Nacos 2.3 to 2.5 and 3.0 to 3.3 on CPython 3.11 to 3.14.

### Changed

- `LockClient` and `SyncLockClient` no longer take `namespace` and `storage`,
  which had no effect: the server names locks by their key across namespaces,
  and locks keep no snapshots.
- `Storage.save_snapshot` raises `OSError` when the write fails, as
  `FileStorage` now does instead of logging it; the client logs the failure and
  saves the value again the next time the server sends it.

### Fixed

- A watch whose configuration filter failed on a change gets that change at
  the retry, instead of staying on the old content until the next change.
- A snapshot whose write failed once is written again, instead of staying
  stale until the value changes.
- A fuzzy watch started after the server refused the same pattern, or after a
  reconnection to a server without fuzzy watch, watches afresh instead of
  failing with the old error.
- Leaving one of several `register` blocks that describe the same instance
  keeps the description of the latest block still open.
- A subscription takes the instances of the server it reconnected to even when
  that server's clock is behind the previous one's.
- A watch, subscription or registration that the server keeps refusing no
  longer delays the others by up to 5 seconds.
- A request sent while a cancelled task cleans up, such as an unsubscription,
  is retried when the connection drops under it, instead of being dropped.
- `try_lock` raises `UnavailableError` once the timeout of the client has
  passed, instead of trying for ever while every connection drops.
- A waiting `lock` that fails with an error of the server leaves the queue of
  the server, instead of blocking the lock until its wait time runs out.
- A background release that the server refuses is logged once and no longer
  holds back the releases of other locks for up to 30 minutes.
- Blocking API: Ctrl+C while a lock or watch is being opened closes it, instead
  of leaving the lock held until the client closes; an iteration whose body is
  running while another thread closes the client ends, instead of raising
  `RuntimeError`.
