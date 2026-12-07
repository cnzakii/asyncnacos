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
- `UnansweredError`, an `UnavailableError` for a request that was sent and got
  no answer, so that the server may have handled it. `UnavailableError` raised
  as itself now says that the server did nothing.

### Changed

- `LockClient` and `SyncLockClient` no longer take `namespace` and `storage`,
  which had no effect: the server names locks by their key across namespaces,
  and locks keep no snapshots.
- `Storage.save_snapshot` raises `OSError` when the write fails, as
  `FileStorage` now does instead of logging it; the client logs the failure and
  saves the value again the next time the server sends it.
- Entering `watch` waits for the server to listen to the configuration as well
  as for its first read, and entering `watch`, `subscribe`, `fuzzy_watch` or
  `register` while the client reconnects waits for the next connection, all
  within the timeout.
- A watch, subscription, registration or fuzzy watch that the server refuses
  for 3 minutes is tried again only every 3 minutes, with a warning each time,
  instead of every 5 seconds.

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
- A request that timed out and reached the server after the requests that
  followed it is corrected within 3 minutes: subscriptions are now made again
  every 3 minutes, as watches are listened to, and a service whose
  registration, deregistration or unsubscription failed or was cut is sent
  again 3 minutes later. Before, such a request could leave an instance
  registered after its `register` block had left, or a subscription without
  pushes, until the connection closed.
- `publish` with `cas_md5` is not sent again when the connection fails after
  the request was sent: it raises `UnansweredError`, since the outcome is
  unknown, instead of `ConflictError` for a write that succeeded.
- A configuration that the server refuses to listen to, such as one whose data
  id it does not accept, no longer keeps every other watch of the client from
  being listened to after a reconnection.
- A deregistration, unsubscription or end of a watch that the server refuses
  is given up after 3 minutes with one warning, instead of being sent every
  5 seconds until the connection closes; its log line no longer names a
  registration.
- Failover data that cannot be read, or that a configuration filter fails on,
  no longer keeps the other watched keys from their failover data; the log
  names the key.
- A request sent while a cancelled task cleans up, such as an unsubscription,
  is retried when the connection drops under it, instead of being dropped.
- `try_lock` raises `UnavailableError` once the timeout of the client has
  passed, instead of trying for ever while every connection drops.
- A request for a lock that gets no answer within the timeout, or that the
  server answers with an error, no longer leaves the lock granted to nobody
  until its TTL runs out, or its place in the queue taken: the client has the
  server release both in the background, and after no answer asks again as a
  new owner, where it stopped waiting for another connection before. It asks
  again only once the server did both or keeps neither anyway, so a
  connection that answers no lock request is not sent more and more of them.
- A background release, or leaving of the queue, is retried after an error of
  the server as well, until the lock would have expired counted from the last
  renewal sent, or for 3 minutes of errors, and given up with one warning.
  None holds back the release of another lock.
- `timeout` ends `lock` and `acquire` on time when a request for the lock is
  still without an answer, instead of up to one request timeout later, and
  the timeout of `try_lock` and `try_acquire` counts from the call, a wait for
  a connection included.
- An acquisition that ends because a server did not answer says so, instead
  of "No server was ready", and one that the closing client ends says that.
- A renewal that got no answer before the TTL ran out is no longer logged as
  a recovery just before the loss of its lock.
- A lease whose renewals got no answer until its TTL ran out is released in the
  background, since one of them may have reached the server.
- `Lease.held` turns false once the TTL has passed since the last successful
  renewal, also while the event loop cannot run, and `Lease.release` then
  raises `LockLostError`; any thread may read `held`.
- `Lease.release` raises `LockLostError` each time it is called on a lost
  lease, not only the first time, also when it was its release that the
  server refused because the client no longer held the lock.
- A `lock` or `try_lock` block that is cancelled from outside while its body
  is shielded stays renewed until the body ends, and loses its lease when the
  lock is lost, instead of staying `held` after the server freed the lock.
- Cancelling a waiting acquisition while its connection closes no longer
  raises `BrokenResourceError`.
- Blocking API: Ctrl+C while a lock or watch is being opened closes it, instead
  of leaving the lock held until the client closes; an iteration whose body is
  running while another thread closes the client ends, instead of raising
  `RuntimeError`.
