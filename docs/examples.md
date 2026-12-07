# Setpoint workspace examples

These examples run from a source checkout. Set `CARGO_TARGET_DIR` to a directory outside the checkout with enough free space before building or running them.

## Restore a missing replica

This example owns its destination files, records cleanup obligations before creating them, periodically verifies contents, and repairs external deletions. Use dedicated source and destination files with no shared ownership, symlink aliases, or hard-link aliases. Destination parent directories must already exist. It copies whole files in memory and repairs interrupted writes on a subsequent pass; it is not an atomic file publication or large-file transfer implementation.

From the repository root:

```sh
cargo build --locked --features sqlite --example file_replica
demo_dir=$(mktemp -d)
printf 'hello\n' > "$demo_dir/source.txt"
replica_id=$(cargo run --quiet --locked --features sqlite --example file_replica -- \
  "$demo_dir/state.sqlite" create "$demo_dir/source.txt" "$demo_dir/copy.txt")
cargo run --quiet --locked --features sqlite --example file_replica -- \
  "$demo_dir/state.sqlite" run
```

Leave `run` active and use another terminal, setting `demo_dir` and `replica_id` to the values from the first terminal:

```sh
# Remove the destination and observe it being restored within the polling interval.
rm "$demo_dir/copy.txt"

# Change desired state; the old destination is cleaned and the new one appears.
cargo run --quiet --locked --features sqlite --example file_replica -- \
  "$demo_dir/state.sqlite" set "$replica_id" "$demo_dir/source.txt" "$demo_dir/moved.txt"

# Inspect state, then request deletion and let the finalizer clean the file.
cargo run --quiet --locked --features sqlite --example file_replica -- \
  "$demo_dir/state.sqlite" show
cargo run --quiet --locked --features sqlite --example file_replica -- \
  "$demo_dir/state.sqlite" delete "$replica_id"
```

Stop with Ctrl-C and restart `run` at any point. Resource state, pending cleanup, event history, and schedules remain in SQLite. File and resource operations are not one atomic transaction; the controller's durable path records make repetition safe.

## Reconcile a parent and a job

```sh
cargo run --locked --example parent_job -- 12
```

A request controller creates a square-computation job, observes its result, and removes the job before releasing the request's finalizer. A separate job controller persists its phase and deadline and uses `RequeueAfter` to resume work. The example prints `12 squared = 144` and completes cleanup. The delay simulates pending work; each reconciliation returns promptly.

Jobs record their parent identity and generation. A changed request replaces obsolete work; a restart adopts an existing job even if creation happened before the parent recorded its identity. The request controller uses `watches_all` because watch references contain no parent field. This full scan is intended for small collections. Relationships and cleanup are application logic in [the example](../examples/support/jobs.rs).

The command uses memory stores. Integration tests exercise both memory and SQLite stores, including runtime restart, changed intent, and deletion while a job is pending. Jobs perform no external side effects; applications that launch external work must also persist cancellation and cleanup obligations.
