# Setpoint

Setpoint is an embeddable Rust control plane for desired state, observed state, and continuous reconciliation. Applications define typed resources and controllers; Setpoint provides lifecycle, storage, scheduling, and notifications.

Setpoint 0.1 requires Rust 1.93 or later. The kernel runs in a Tokio application and has no Kubernetes dependency. See the [API reference](https://docs.rs/setpoint) and the [changelog](CHANGELOG.md).

## Architecture map

Run `locus` from the workspace root for the [architecture map](architecture.locus).
`locus context setpoint.runtime --brief` shows the runtime's responsibilities and constraints.
`locus check` checks source attribution, declared relationships, and the kernel
boundary. The scope covers the maintained implementation, example, guest, and
tool source. Test harnesses and scaffold inputs copied verbatim into generated
modules are explicitly excluded in [locus.toml](locus.toml).

The [controller runner](src/runtime/controller.rs) subscribes before recovery,
rereads the resource before invoking the reconciler, and saves the next schedule
through the store. [Memory](src/store/memory.rs) and [SQLite](src/store/sqlite.rs)
apply the [same lifecycle and revision rules](src/store/mutation.rs) within their
own atomic write boundaries. The [server](server/src/registry.rs) delegates
resource writes to a registered typed store after admission. The
[daemon](daemon/src/lib.rs) composes that server with a controller for pinned WASM
invocations.

`locus observe` examines supported references from the core crate root. It skips
conditional modules and cannot follow re-export chains. The wider workspace
relationships were traced in source.

On a new checkout under `/mnt/code`, create a per-checkout state directory on a
filesystem with available space and point `.locus` to it before the first
`locus work` call. For example, with an existing userspace state directory on a
filesystem outside `/mnt/code`:

```sh
setpoint_locus_state=$(mktemp -d "${XDG_STATE_HOME:-$HOME/.local/state}/setpoint-locus.XXXXXXXX")
ln -sT "$setpoint_locus_state" .locus
locus work onboard --onboarding --intent "Establish the Setpoint architecture baseline"
locus context setpoint.runtime --work onboard --brief
locus check --complete onboard --feedback docs/locus-onboarding.toml
```

## Cargo features

| Feature | Enables |
| --- | --- |
| Default | The typed model, runtime, and `MemoryStore` |
| `sqlite` | `SqliteStore` with bundled SQLite |
| `postgres` | `PostgresDatabase`, `PostgresStore`, and session ownership |
| `schema` | `schemars::JsonSchema` for `ResourceRef` |
| `sqlite,postgres` | Both durable backends and the offline `setpoint-migrate` command |

Features are additive. HTTP and WASM are available in separate crates.

## Database backends

Setpoint hosts can use SQLite or `PostgreSQL` for durable resource state, history, and
retry schedules. See the [database setup and migration guide](docs/database-backplane.md).

## What is implemented

- Typed specs and status payloads, UUID identities, conditions, and structured events.
- Independent spec/status mutations with optimistic revision checks.
- Explicit finalizers, deletion intent, and physical deletion after cleanup.
- Memory, SQLite, and `PostgreSQL` storage with shared resource transition rules.
- Bounded watches with explicit resync after lag; cross-connection SQLite notifications.
- Named controllers, dependency watches, a deduplicated queue, and bounded concurrency.
- Immediate and delayed requeue, configurable error policy, and exponential backoff.
- Persistent delayed work, startup recovery, periodic revision scans, and graceful shutdown.
- `tracing` spans/events for reconciliation duration, count, errors, retries, deadlines, and queue depth.

## Use in an application

```toml
[dependencies]
setpoint = "0.1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

Save this as `src/main.rs` and run `cargo run`. The process prints `observed 42` after the controller records the current desired value.

The status envelope supplies `observed_generation` and `conditions`; `ResourceSpec::Status` is the application's typed payload inside `status.data`.

```rust
use std::{sync::Arc, time::Duration};
use serde::{Deserialize, Serialize};
use setpoint::{
    async_trait, Action, CancellationToken, Controller, MemoryStore, Mutation,
    Reconciler, Resource, ResourceSpec, Runtime, Store, StoreError,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Setting { value: u32 }

impl ResourceSpec for Setting {
    const KIND: &'static str = "Setting";
    type Status = u32;
}

struct Observe(CancellationToken);

#[async_trait]
impl Reconciler<Setting> for Observe {
    type Error = StoreError;

    async fn reconcile(
        &self,
        mut resource: Resource<Setting>,
        store: Arc<dyn Store<Setting>>,
    ) -> Result<Action, StoreError> {
        resource.status.data = resource.spec.value;
        resource.status.observed_generation = resource.metadata.generation;
        store.mutate(
            resource.metadata.uid,
            resource.metadata.revision,
            Mutation::Status(resource.status),
        ).await?;
        self.0.cancel();
        Ok(Action::AwaitChange)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::<Setting>::new()?);
    let initial = store.create(Setting { value: 42 }, None).await?;
    let shutdown = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new("observe", store.clone(), Observe(shutdown.clone())))?;
    tokio::time::timeout(Duration::from_secs(5), runtime.run(shutdown)).await??;
    let observed = store.get(initial.metadata.uid).await?.ok_or("missing setting")?;
    assert_eq!(observed.status.observed_generation, observed.metadata.generation);
    assert_eq!(observed.status.data, 42);
    println!("observed {}", observed.status.data);
    Ok(())
}
```

For a long-running application, keep the shutdown token in the host and cancel it when the application stops. For durability, enable `sqlite` and use `SqliteStore::<Setting>::open(path).await?` in place of `MemoryStore::new()`. Each kind has its own typed handle; multiple kinds can share a database. Stable kind names and compatible payload schemas are the application's responsibility.

The optional `schema` feature implements `schemars::JsonSchema` for `ResourceRef`,
so application specs containing references can derive their own JSON Schemas.
It adds no registry, admission policy, or runtime behavior to Setpoint.

`Controller::watches(related_store.watch().await?, mapper)` adds a dependency watch. The mapper receives kind/UID references, including deleted identities, and returns primary resource IDs. Resyncs of a related watch requeue all primaries. For small collections whose relationships cannot be determined from references alone, `Controller::watches_all(watch)` rescans and requeues all primaries on each related change. There is no automatic ownership graph or cascading deletion.

SQLite operations await per-connection admission before using a blocking worker.
Admission runs independently of the caller so temporarily suspended watch futures
cannot strand the queue. Already-dispatched calls continue after caller cancellation;
committed writes still notify watchers. A worker panic retains the existing poisoned
connection error. Connections opened separately retain independent admission queues.

SQLite subscriptions on the same open store (including clones) share one 250 ms
version poll and a shared revision check after database changes. Schedule, history
and other-kind writes leave unchanged subscriptions asleep. The poll lives only
while subscriptions exist, continues when a subscriber is temporarily unpolled,
and reports a shared failure with its original
source to every subscriber. Local notifications (including lag) prevent a later
external deletion from being hidden by an unchanged shared snapshot. Separate opens
retain independent connections and polls.

SQLite watches compare this kind's resource identities and revisions after detecting
a cross-connection database write. History, retry schedules and other kinds do not
invalidate an unchanged resource collection. Local notifications remain immediate;
external resource changes still produce a resync within the polling interval.
Revision comparisons and local notification acknowledgements use a covering index
computed from canonical resource JSON. They do not deserialize application specs
or statuses. Opening an existing schema-v1 database adds this derived index without
rewriting resources; SQLite maintains it for every writer. Ordinary `get`/`list`
reads still perform full typed decoding, and invalid watch revisions fail visibly.

## Mutation and scheduling contract

| Operation | Generation | Revision | Lifecycle |
| --- | --- | --- | --- |
| Create | 1 | 1 | Fresh UUID, empty finalizers, default status |
| Change spec | +1 | +1 | Rejected once deletion starts |
| Change status | Unchanged | +1 | Allowed during deletion |
| Add/remove finalizer | Unchanged | +1 if changed | New finalizers rejected during deletion |
| Request deletion | Unchanged | +1 if retained | Removed immediately without finalizers |
| Remove last finalizer during deletion | — | — | Physically removed; schedules cascade, events remain |
| Identical write | Unchanged | Unchanged | Still checks the expected revision; emits no notification |

All mutations use `Store::mutate(uid, expected_revision, Mutation::...)`. A conflict requires a fresh read. Status replacement is scoped independently of spec but still uses the resource revision, preventing lost updates between writers. Names are display labels, not unique keys.

`Mutation::StatusWithEvent { status, event }` commits observations and one event
atomically. The subject must match the resource. Invalid status/events, revision
conflicts, and duplicate event IDs commit neither part. An unchanged status still
appends the event without advancing the resource revision or emitting a resource
notification. Event content remains application-owned. After an uncertain result,
reread status/history; this is not an idempotent retry interface.

The scheduler keeps the earliest outstanding deadline for each resource. A controller/resource pair never runs concurrently inside one logical runtime. A change during a reconcile keeps another pass pending. Each pass rereads the store.

`AwaitChange` stops timer retries, `RequeueNow` schedules another pass, and `RequeueAfter` sets a deadline that new state can preempt. Override `Reconciler::error_policy` for fixed delay, immediate retry, or waiting for change. The default doubles from one second to a 60-second cap and resets on success.

Status writes made through the store passed to `reconcile` are acknowledged by that
pass and do not immediately wake the same controller. Use the returned action to
request its next pass. External writes, related-resource changes, and the
controller's own spec/lifecycle edits still wake it. Mutations through a separately
held store handle are treated as external writes.

SQLite stores delayed work by controller, resource, and revision. Startup lists every resource: matching saved revisions retain their deadline; changed revisions and resources without a saved deadline run immediately. An in-flight attempt leaves its old due record until completion, so a restart retries unfinished work. In-memory stores have the same semantics while the store handle survives, but do not survive process exit.

Graceful cancellation stops dispatch and waits for active reconciliations to finish and save their schedules. Store/watch failures and task panics signal peer controllers to stop before draining active work, then return an error. Applications decide whether to restart the runtime. Reconcilers must return for graceful shutdown to complete; dropping the runtime future aborts tasks. Already-started blocking SQLite operations can still commit after caller cancellation and publish their local notifications from the database worker.

## `FileReplica` demonstration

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

## Parent/job demonstration

```sh
cargo run --locked --example parent_job -- 12
```

A request controller creates a square-computation job, observes its result, and removes the job before releasing the request's finalizer. A separate job controller persists its phase and deadline and uses `RequeueAfter` to resume work. The example prints `12 squared = 144` and completes cleanup. The delay simulates pending work; each reconciliation returns promptly.

Jobs record their parent identity and generation. A changed request replaces obsolete work; a restart adopts an existing job even if creation happened before the parent recorded its identity. The request controller uses `watches_all` because watch references contain no parent field. This full scan is intended for small collections. Relationships and cleanup are application logic in [the example](examples/support/jobs.rs).

The command uses memory stores. Integration tests exercise both memory and SQLite stores, including runtime restart, changed intent, and deletion while a job is pending. Jobs perform no external side effects; applications that launch external work must also persist cancellation and cleanup obligations.

## Media reference consumer

The separate [`setpoint-media` application](consumers/media/README.md) imports local media files into a managed library through durable import jobs. It supports bounded chunk copying, restart recovery, source changes, output repair, and finalizer cleanup. Media behavior lives in `consumers/media`; it uses the public Setpoint API without kernel changes.

```sh
cargo run --locked -p setpoint-media -- /path/to/state add /path/to/source.flac track.flac
cargo run --locked -p setpoint-media -- /path/to/state run
```

Use `show` for item status and `jobs` for copy progress. Optional `probe <item-uid>` requests use local ffprobe to extract metadata; `probes` reports their results and failures. See the consumer README for editing intent, deleting imports, and provider requirements.

The separate [ARR project](docs/arr-project.md) uses a sibling repository and a local Setpoint dependency. Its first slice registers existing files, inspects them with ffprobe, and reconciles selected artifacts against episode intent. Later increments will test distinct television/music models, managed imports, provider replacement, and broader recovery behavior, with concrete consumer needs driving generic framework improvements.

## Module toolchain

[`cargo-setpoint`](tools/cargo-setpoint/README.md) creates independent Rust modules,
builds validated WASM component bundles, and runs byte-fixture tests. It supplies
`new`, `doctor`, `build`, `verify`, `run`, and `test` commands. Install it with
`cargo install --locked cargo-setpoint`, or use
`cargo run --locked -p cargo-setpoint -- <command>` during development.

## Optional reusable packages

- [Content](extensions/content/README.md): artifact availability and acquisition lifecycle.
- [Tracked inputs](extensions/inputs/README.md): revision and membership observations over host-owned stores.
- [Selection](extensions/selection/README.md): independent eligibility and ranking opinions.
- [Snapshots](extensions/snapshot/README.md): refreshable external data with retained success and retry evidence.
- [Filesystem](extensions/filesystem/README.md): byte evidence, owned staging and non-replacing publication mechanics.
- [Publication](extensions/publication/README.md): authorized new-destination lifecycle over host-owned journals.
- [Git outputs](extensions/git/README.md): immutable artifact manifests delivered to a configured results branch.

ARR consumes these implementations through its existing registry and adapters.
The controller packages do not add media or protocol policy to the kernel.
Selection is also exercised with document resources through the Setpoint server registry.

## REST/SSE daemon

[`setpoint-daemon`](daemon/README.md) hosts durable, digest-pinned module invocations
with SQLite, desired-spec REST mutations, kind/schema/module discovery, activity
history, and SSE invalidation streams. It binds to loopback and coordinates one
local controller runtime per database.

```sh
cargo run --locked -p setpoint-daemon -- \
  --database /path/to/state.sqlite --module echo=/path/to/module-bundle
```

The [daemon guide](daemon/README.md) includes a complete scaffold/build/run example,
API requests, revision handling, SSE resynchronization, and restart behavior.
The shared [`setpoint-server` library](server/README.md) exposes existing typed
application stores, async admission, optional frontend hosting, and an optional
[`/mcp` endpoint](server/README.md#mcp-endpoint) for discovery, resource CRUD, and
history. Enable the daemon's `mcp` feature to expose the endpoint. MCP tools and REST share the same registered stores and admission rules.
The kernel remains independent of HTTP, MCP, and WASM.

## WASM extension consumer

The separate [WASM media-label consumer](consumers/wasm-labels/README.md) runs
local digest-pinned components through the optional `setpoint-wasm` host crate.
It persists input tags and policy selection, validates results, and supports
replacement without rebuilding the host. Guest failures use normal durable retries.
The kernel has no WASM dependency. The interface remains a provisional pure
transformation contract, with no guest access to resource stores or external I/O.

## Future package distribution

Future extension distribution is tracked in the [package-layer direction](docs/package-layer.md). OCI artifacts are a candidate to evaluate with `oci-client` and `oci-spec` when that layer is designed. Package and distribution concerns stay above the core/kernel; this MVP adds no OCI dependency. The optional WASM consumer loads local components independently of package distribution.

## Development and evidence

See the [Cargo release process](docs/cargo-release.md) for package order and consumer checks.

Workspace consumer tests require `ffmpeg` and `ffprobe` on PATH; core-only tests do not.

```sh
rustup target add wasm32-unknown-unknown
scripts/build-wasm-components.sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo clippy --locked --all-targets --no-default-features -- -D warnings
cargo test --locked --workspace --all-features
cargo test --locked --no-default-features
RUSTDOCFLAGS='-D warnings' cargo doc --locked --workspace --all-features --no-deps
```

Tests exercise the shared store contract, competing status writers, finalizer races, silent notifications, watch lag, cross-connection notifications, deadlines, backoff, dependency wakeups, and shutdown. SQLite tests abort callers during writes and inject a rejected update. A process test kills active reconciliations at finalizer, external-write, and cleanup boundaries, then verifies recovery against the latest intent. The `FileReplica` suite also exercises partial writes and unlink-before-checkpoint windows. See the [reliability evidence](docs/reliability.md) for the reproduced failures and coverage limits. This is not exhaustive power-loss testing or distributed-controller validation.

See [implementation decisions and upstream references](docs/implementation.md). SQLite uses a dedicated database, WAL, FULL synchronous commits, and foreign-key cleanup. All database operations run off async worker threads. List/event queries are currently unpaginated, events have no automatic retention, and application payload migrations remain application-owned. The optional daemon supplies a local HTTP service and process ownership lock. No distributed locks, leases, leader election, or metrics exporter are included.

## License

Setpoint is available under either the [MIT license](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE).
