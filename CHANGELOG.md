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
  lock for a fixed TTL. Locks need Nacos 3.3 or later and raise
  `UnsupportedError` on older servers.
- `asyncnacos.sync`: `SyncConfigClient`, `SyncNamingClient` and
  `SyncLockClient`, blocking clients with the same shape. Ctrl+C during a
  blocking call cancels it and raises `KeyboardInterrupt`.
- Username and password or access-key authentication, static server lists or
  an address server, TLS, local snapshots and failover files.
- Support for Nacos 2.3 to 2.5 and 3.0 to 3.3 on CPython 3.11 to 3.14.
