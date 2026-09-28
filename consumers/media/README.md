# Local media consumer

`setpoint-media` is the first application consumer of Setpoint. It keeps local source files imported into a managed library through item and import-job controllers. An optional durable probe request asks a third controller to extract local container, stream, and embedded-tag metadata with ffprobe. Importing itself treats contents as opaque bytes; it does not require ffprobe.

The application is a separate Cargo package and depends only on Setpoint's public API. All media types, relationships, paths, and import rules live here.

The separate [ARR project](../../docs/arr-project.md) uses this consumer's implementation experience to develop a broader media application. This importer's path-based `MediaItem` is specific to local copying; it does not define ARR's future entity, artifact, or location contracts.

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

## Local metadata provider

Install ffprobe from your FFmpeg distribution to use metadata requests. With the runtime active:

```sh
probe_id=$(cargo run --quiet --locked -p setpoint-media -- "$state_dir" probe "$item_id")
cargo run --quiet --locked -p setpoint-media -- "$state_dir" probes

# Remove the metadata request while retaining the import.
cargo run --quiet --locked -p setpoint-media -- "$state_dir" unprobe "$probe_id"
```

`probe` returns a new request UUID. Each invocation creates an independent request, which waits for a completed import and keeps its metadata current. `probes` reports `pending`, `waiting`, `running`, `ready`, or `blocked`. Ready metadata includes the provider version, container format and duration, stream types/codecs/dimensions/audio properties, and embedded container/stream tags. Unsupported or absent fields remain absent; provider duration and sample-rate strings are preserved.

The default executable is `ffprobe` on PATH. Select another with `run /path/to/ffprobe`, or `Library::with_ffprobe` when embedding the consumer. A missing executable, unsupported input, malformed response, or provider failure becomes a visible blocked request and retries with backoff; it does not invalidate an otherwise completed file import. During retries the last failure remains visible. Fix the executable or input and the existing request can recover.

Probe requests and observations are stored in SQLite. An interrupted `running` request repeats the read-only inspection after restart. Ready metadata is cached against the item generation, import job, and published file's length/mtime; unchanged input does not launch another subprocess, even after restart. Changing only the executable does not invalidate that cache; create a new request to intentionally reprobe. The controller checks current intent and the file before and after inspection and discards results when they differ. Requests are removed once their item is deleting or absent, including on startup. Cancelling a request discards any in-flight result; an already-running inspection may finish before its deadline. Dropping the runtime kills its active provider subprocesses.

The adapter invokes ffprobe with an argument array, closed stdin, a 15-second deadline, a 4 MiB JSON limit, and a 64 KiB diagnostic limit. Timeout and output-limit errors kill and reap the subprocess. It permits only file protocols and requires valid UTF-8 metadata rather than accepting replacement strings. These process controls are not an OS sandbox, and abrupt termination of the entire host process does not guarantee termination of an external child on every OS. The provider options follow the official [ffprobe documentation](https://ffmpeg.org/ffprobe.html) and [protocol whitelist documentation](https://ffmpeg.org/ffmpeg-protocols.html#Protocol-Options).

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

Provider tests use actual ffmpeg-generated audio and ffprobe, plus controlled subprocesses for failures, malformed/oversized output, timeouts, and cancellation. Controller tests cover import readiness, stale results, interrupted requests, cached observations after reopening SQLite, source/intent changes, deletion, and retry backoff. Running the consumer suite requires `ffmpeg` and `ffprobe` on PATH; CI installs FFmpeg before workspace checks.

A CLI smoke run on 2026-09-27 imported a generated 128 MiB file, killed the runtime with SIGKILL after observing a 2 MiB checkpoint, and restarted it. The completed file's SHA-256 matched the source. It then changed intent while offline, verified generation 2 and removal of the previous output, deleted the item, and confirmed cleanup retained the source. Both graceful shutdowns exited successfully. This was a manual process test, separate from the automated suite.

Source change detection uses length and modification time, not content hashes. Same-size modifications that preserve timestamps, and same-size corruption of published files, are not detected. Source writers are not locked; continuously changing input may never converge. The output rename and SQLite status update are separate operations. Tests establish selected process-recovery behavior, not power-loss guarantees or filesystem-wide transactions.

Resource listing and related wakeups scan the small local collection. There is no network metadata lookup, downloader, indexer, playback interface, distributed runtime, package loader, or OCI dependency in this slice. Local probing is a concrete application adapter; no generic plugin or provider framework is required by it.
