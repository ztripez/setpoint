# setpoint-snapshot

Refresh external data into the status of an application-owned Setpoint resource.
Use it for manual or periodic refreshes that retain the last successful payload
when a provider fails.

## Install

Use Rust 1.93 or later.

```sh
cargo add setpoint-snapshot
```

## Use

1. Implement `Snapshot` on your resource spec. Map status into an
   `Observation` containing the generation, last successful fetch time, and
   any persisted retry deadline.
2. Supply a `Policy` with the provider retry delay and history source. Decide
   which provider failures become status observations and which operational
   failures the runtime should retry.
3. Call `reconcile` from your controller with a fetch callback that returns the
   complete payload. Provide authentication, pagination and payload validation
   through that callback.

## Scheduling and persistence

A resource is fetched when its generation changes, a configured refresh
interval elapses, or a retry becomes due. Deleting resources and unchanged
successful manual snapshots are skipped. A new generation can bypass an older
provider cooldown. Failures retain the last successful payload and status writes
use optimistic revisions.

Persist the retry deadline through `Snapshot::failed` to retain provider
cooldowns across restarts. Without that field, the returned action can schedule
a retry for the current pass. The host chooses the cadence, retry policy and
status schema.

See the [Rust API reference](https://docs.rs/setpoint-snapshot).
