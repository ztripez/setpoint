# Local media consumer

`setpoint-media` is the first application consumer of Setpoint. It keeps local source files imported into a managed library using two resource kinds and two controllers. It treats file contents as opaque bytes: this slice does not identify media, fetch metadata, download from providers, or transcode.

The application is a separate Cargo package and depends only on Setpoint's public API. All media types, relationships, paths, and import rules live here.

## Run

From the repository root, using a dedicated state directory and an existing source file:

```sh
cargo build --locked -p setpoint-media

# Set these to your own paths. Relative source paths are resolved when submitted.
state_dir=/path/to/media-state
source_file=/path/to/original-track.flac

item_id=$(cargo run --quiet --locked -p setpoint-media -- \
  "$state_dir" add "$source_file" track.flac)
cargo run --quiet --locked -p setpoint-media -- "$state_dir" run
```

Leave `run` active. In another terminal, with the same `state_dir` and `item_id`:

```sh
cargo run --quiet --locked -p setpoint-media -- "$state_dir" show
cargo run --quiet --locked -p setpoint-media -- "$state_dir" jobs

# Change the requested source or destination filename.
cargo run --quiet --locked -p setpoint-media -- \
  "$state_dir" set "$item_id" /path/to/revised-track.flac revised.flac

# Remove the imported copy and its jobs; retain the original source.
cargo run --quiet --locked -p setpoint-media -- "$state_dir" delete "$item_id"
```

`add` prints the item UUID. `show` and `jobs` print typed resource snapshots as JSON, including generation, observed generation, progress, conditions, and failures. A ready item's `status.data.path` points to the published file. Deletion completes while `run` is active, including after a restart. Stop the runtime with Ctrl-C. Run one runtime per state directory; separate CLI processes can submit and inspect intent while it runs.

The directory contains `state.sqlite` and `files/<job-uuid>/<file-name>`. Filenames contain no directory components. Each job has its own directory, so separate items may use the same filename. Sources must be regular files outside the state directory and remain available for repair. Importing copies the source; it never moves or deletes it.

## Stored work and recovery

```mermaid
flowchart LR
  Intent[Add or change MediaItem] --> Parent[Item controller]
  Parent --> Job[ImportJob for item generation]
  Job --> Copy[Import controller: one chunk]
  Copy --> State[Checkpoint in SQLite]
  State --> Copy
  Copy --> Publish[Rename complete staging file]
  Publish --> Ready[Job ready]
  Ready --> Parent
```

The item controller registers its cleanup obligation before creating a job. The job stores the item UUID and generation, allowing adoption if the process exits between creation and the parent status update. A changed generation first deletes its obsolete job and waits for cleanup; it then creates the replacement. This policy can leave a gap in availability during an intent change.

The import controller registers its finalizer before touching files. It copies at most 1 MiB per reconciliation into `.partial`, flushes the bytes, and checkpoints the offset. On restart, uncheckpointed bytes are truncated before resuming. Missing or shortened staging files restart the copy. A complete staging file is renamed to its final filename before marking the job ready. If the rename succeeds but the status update is interrupted, recovery recopies and republishes rather than assuming an existing file is current.

Each ready job polls once per second. A source length or modification-time change starts another copy; missing or differently sized output also triggers repair. A source change during copying invalidates the checkpoint. I/O failures are recorded in job status, shown as `Blocked` on the parent, and retried with Setpoint's default backoff. Cleanup failures retain both resources and finalizers until the obstruction is resolved.

Deletion removes only the job's known staging and output files, then its empty directory. Unexpected entries stop cleanup and remain untouched. Managed directory/file symlinks are rejected. Use a directory exclusively owned by this application: these checks are not protection against a hostile process racing filesystem operations, hard-link substitution, or replacing the root directory.

## Evidence and limits

The consumer tests cover reopened SQLite checkpoints, uncheckpointed writes, interrupted publication and cleanup, stale job adoption, changed intent during a copy, changed sources, empty files, lost staging with an older output, visible cleanup failures, invalid paths, and symlink rejection. A live two-controller test covers source disappearance/recovery, external output deletion, source updates, and finalization.

A CLI smoke run on 2026-09-27 imported a generated 128 MiB file, killed the runtime with SIGKILL after observing a 2 MiB checkpoint, and restarted it. The completed file's SHA-256 matched the source. It then changed intent while offline, verified generation 2 and removal of the previous output, deleted the item, and confirmed cleanup retained the source. Both graceful shutdowns exited successfully. This was a manual process test, separate from the automated suite.

Source change detection uses length and modification time, not content hashes. Same-size modifications that preserve timestamps, and same-size corruption of published files, are not detected. Source writers are not locked; continuously changing input may never converge. The output rename and SQLite status update are separate operations. Tests establish selected process-recovery behavior, not power-loss guarantees or filesystem-wide transactions.

Resource listing and related wakeups scan the small local collection. There is no provider API, network downloader, indexer, playback interface, distributed runtime, package loader, or OCI dependency in this slice. The next consumer increment should add a concrete metadata or acquisition provider using the same resource boundaries.
