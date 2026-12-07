# setpoint-inputs

Add the library with `cargo add setpoint-inputs`. See the [Rust API reference](https://docs.rs/setpoint-inputs).

Revision-tracked reads over a host's existing authoritative Setpoint stores.
The package owns `InputVersion`, `ResourceReader`, and `Inputs`; it does not
open stores, register resources, run controllers, or depend on an HTTP server.

Implement `ResourceReader` on the host registry. Its default typed reads decode
the canonical resource envelope; a host may override those reads to use its
existing typed store directly. ARR does that for SQLite; Setpoint server uses
its registered resource access interface. Both use the same tracking code.

`read` and `list` retain revisions for a durable decision. `observe`,
`observe_collection`, and `observe_resources` participate in the current
evaluation's coherence check without retaining revisions. Collection membership
is checked even when initially empty. Reading conflicting revisions cannot erase
the mixed observation. Missing resources are distinct from storage failures.

`Inputs::context` exposes only host-selected read-only configuration. ARR supplies
its state directory path and Setpoint server supplies unit; neither exposes its
write-capable registry through this method. Implementors must preserve that
capability boundary.

`current()` is a read check, not a transaction, snapshot isolation, or a fence
against concurrent side effects. An action controller must revalidate authority
before performing external work. Retained versions do not encode collection
membership, so consumers must reevaluate collection gates when authorizing work.

Cross-host tests live in `server/tests/tracked_inputs.rs`; ARR retains its
SQLite-backed dependency tests.
