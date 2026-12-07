# setpoint-publication

Add the library with `cargo add setpoint-publication`. See the [Rust API reference](https://docs.rs/setpoint-publication).

A non-replacing publication controller over an application's existing resource
spec and durable work journal. This optional package uses Setpoint stores and
the byte operations in `setpoint-filesystem`; it has no media types or provider
implementations.

The controller owns finalizer ordering, recovery-before-cancellation, frozen
intent checks, staging/verification/publication progression, ready-file
observation, cleanup sequencing and finalizer release. All domain authority,
directory policy, transfer strategy and independent-output handoffs are explicit
required adapter callbacks. There is no permissive default adapter.

Implement `Adapter<S>` and run `PublicationController` through the normal
Setpoint runtime. The `Phase`, `Paths` and `Approval` types are temporary
projections of the host's canonical journal, not new persisted resource models.
The host checkpoints its schema using optimistic revision checks. Hosts that
record their own failure diagnostics can use `reconcile_resource` to retain
the latest resource envelope when recovery made progress before a later error.

For a new destination the order is:

1. Register the staging finalizer before preparing or copying.
2. Freeze authorized input/path evidence in the host journal.
3. Revalidate step authority, persist prerequisite progress, then stage bounded work.
4. Verify complete staging against its frozen stamp and digest.
5. Recheck commit authority and the resource revision after verification.
6. Recheck source and parents, then publish without overwriting a different inode.
7. Persist Ready, retain output independently of the source and clean private staging.

A lost commit checkpoint is recovered only from the same staging/destination
inode and verified staging bytes. Recovery precedes new authorization checks and
cancellation because a later pause cannot revoke a commit that already happened.
Deletion performs that recovery before cleanup and finalizer removal. Cleanup
failures retain ownership. Filesystem and store failures propagate to the host;
they are not reported as successful publication.

The host must supply trusted parent-directory validation and exact cleanup
authority. The path-based byte helpers do not protect against hostile filesystem
races or create atomic transactions across application inputs and the filesystem.
The fresh resource check narrows stale-work races; it is not a filesystem fencing
token. Unsupported same-filesystem hard-link operations fail explicitly.

ARR uses this controller for active new-destination journals. Replacement and
historical ownership states stay in ARR, along with media suitability, guards,
directory creation receipts, clone/link choice, cancellation schema and output
inspection. Its persisted kinds, phases and finalizer identity are unchanged.

`tests/documents.rs` is a plain-text installer with its own SQLite schema. It
tests denied authority, cancellation, failed cleanup, changed status during
authorization, frozen intent, foreign destinations, changed staging/output and
lost-checkpoint recovery after reopen, source loss and deletion.

```sh
cargo test -p setpoint-publication
```

## Retained replacement transactions

`replacement::Paths` projects application-owned staging, destination, backup,
swap and cooperative lock names. `prepare` verifies the reviewed predecessor,
retains and syncs its backup, and reserves the swap. It returns a `Prepared`
transaction that holds the lock. The caller revalidates current authorization,
dependencies, source and parents before calling `Prepared::commit`; dropping it
instead retains the predecessor and backup without committing. Commit consumes
the transaction, checks staging and exact destination/swap ownership, atomically
renames the swap, and syncs the parent.

After a lost acknowledgement, `recover` requires both the exact staging inode
at the destination with its verified bytes and the verified predecessor backup.
It never creates missing recovery evidence. `cleanup_swap` only removes the
staging inode's private swap link; it never removes the predecessor backup.

This is a reusable filesystem transaction, not a second replacement resource
schema or a replacement policy engine. ARR retains review selection, resource
journals, cancellation/finalizer orchestration and predecessor ownership handoff.
Its original private filenames and shared lock identity are preserved. Other
application transitions can use `replacement::commit_lock` with that same name.
The cooperative lock does not protect against unrelated filesystem writers.

`tests/replacement.rs` exercises plain-text upgrades, dropped transactions, lock
contention, replay, missing recovery evidence, changed inputs and foreign names.
