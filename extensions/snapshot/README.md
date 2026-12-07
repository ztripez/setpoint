# setpoint-snapshot

Add the library with `cargo add setpoint-snapshot`. See the [Rust API reference](https://docs.rs/setpoint-snapshot).

Optional reconciliation support for refreshable external snapshots. Applications
own their resource specs, payloads, status schemas, provider clients and error
classification. Setpoint's existing runtime remains responsible for scheduling.

Implement `Snapshot` for a resource spec and call `reconcile` from its controller.
The implementation projects scheduling evidence from canonical status, maps a
complete successful payload into that status, and records a failure without
discarding the previous payload. No second stored snapshot model is introduced.

The helper:

- Skips deleting resources and successful unchanged manual snapshots.
- Derives periodic refresh from persisted fetch time and an authored interval.
- Honors a persisted provider retry deadline for the observed generation.
- Allows a new spec generation to bypass an older cooldown.
- Invokes the fetch callback only when due.
- Records classified provider failures while retaining last-good observations.
- Propagates operational failures to the runtime's retry handling.
- Commits status and Ready-condition history with optimistic revision checks.

The host supplies the retry delay, history source and condition reason. There is
no default cadence or provider-specific rate policy. `Observation` is a temporary
projection of existing status, not a resource or serialized contract.

A resource without a retry-deadline field can return `None` and ignore the deadline
passed to `failed`. Its immediate reconcile result still requests a retry, but it
does not gain durable cooldown evidence by using this helper. ARR's existing
search resources behave this way; its catalog resources persist retry deadlines.

ARR's TVDB and TVmaze search/catalog controllers use this helper. Parsing,
authentication, pagination, completeness/identity validation, interval bounds and
media conversion stay in ARR. Existing resource kinds and status fields are
unchanged.

`tests/documents.rs` exercises non-media snapshots using SQLite reopen, including
cooldown retention, manual recovery, periodic refresh, operational failures,
stale completions and deadline overflow.

```sh
cargo test -p setpoint-snapshot
```
