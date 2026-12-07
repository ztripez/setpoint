# Setpoint

Setpoint is an embeddable Rust control plane for desired state, observed state, and continuous reconciliation. Applications define typed resources and controllers; Setpoint provides lifecycle, storage, scheduling, and notifications.

Setpoint 0.1 requires Rust 1.93 or later. Embed the kernel in a Tokio application. See the [API reference](https://docs.rs/setpoint) and the [changelog](https://github.com/ztripez/setpoint/blob/main/CHANGELOG.md).

## Quickstart

Run `cargo new setpoint-demo`, enter the new directory, and add these dependencies to `Cargo.toml`.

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

## Cargo features

| Feature | Enables |
| --- | --- |
| Default | The typed model, runtime, and `MemoryStore` |
| `sqlite` | `SqliteStore` with bundled SQLite |
| `postgres` | `PostgresDatabase`, `PostgresStore`, and session ownership |
| `schema` | `schemars::JsonSchema` for `ResourceRef` |
| `sqlite,postgres` | Both durable backends and the offline `setpoint-migrate` command |

Features are additive. HTTP and WASM are available in separate crates.

For durable state, enable `sqlite` and construct a `SqliteStore`, or enable
`postgres` and obtain a typed store from `PostgresDatabase`. A database can hold
several resource kinds. See [database setup and migration](https://github.com/ztripez/setpoint/blob/main/docs/database-backplane.md) for connection and recovery requirements.

## Resource lifecycle and recovery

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

The runtime keeps the earliest pending deadline for each resource. A controller/resource pair never runs concurrently inside one logical runtime. A change during a reconcile keeps another pass pending. Each pass rereads the store.

`AwaitChange` stops timer retries, `RequeueNow` schedules another pass, and `RequeueAfter` sets a deadline that new state can preempt. Override `Reconciler::error_policy` for fixed delay, immediate retry, or waiting for change. The default doubles from one second to a 60-second cap and resets on success.

Status writes made through the store passed to `reconcile` are acknowledged by that
pass and do not immediately wake the same controller. Use the returned action to
request its next pass. External writes, related-resource changes, and the
controller's own spec/lifecycle edits still wake it. Mutations through a separately
held store handle are treated as external writes.

SQLite stores delayed work by controller, resource, and revision. Startup lists every resource: matching saved revisions retain their deadline; changed revisions and resources without a saved deadline run immediately. An in-flight attempt leaves its old due record until completion, so a restart retries unfinished work. In-memory stores have the same semantics while the store handle survives, but do not survive process exit.

Graceful cancellation stops dispatch and waits for active reconciliations to finish and save their schedules. Store/watch failures and task panics signal peer controllers to stop before draining active work, then return an error. Applications decide whether to restart the runtime. Reconcilers must return for graceful shutdown to complete; dropping the runtime future aborts tasks. Already-started blocking SQLite operations can still commit after caller cancellation and publish their local notifications from the database worker.

## Choose a package

| Package | Use it to |
| --- | --- |
| [`setpoint-server`](https://docs.rs/setpoint-server) | Expose existing resources over REST and SSE. Enable `mcp` to add MCP on the same listener. |
| [`setpoint-inputs`](https://docs.rs/setpoint-inputs) | Track authoritative source revisions during controller evaluation. |
| [`setpoint-content`](https://docs.rs/setpoint-content) | Reconcile artifact availability and provider-owned acquisition work. |
| [`setpoint-snapshot`](https://docs.rs/setpoint-snapshot) | Periodically refresh external data into an application's resource status. |
| [`setpoint-selection`](https://docs.rs/setpoint-selection) | Filter and rank candidates using application-defined policies. |
| [`setpoint-filesystem`](https://docs.rs/setpoint-filesystem) | Observe regular files, copy into owned staging, and create new destinations. |
| [`setpoint-publication`](https://docs.rs/setpoint-publication) | Drive authorized file publication and recover a previously committed file operation. |
| [`setpoint-git`](https://docs.rs/setpoint-git) | Publish an immutable artifact manifest to a configured Git branch. |
| [`setpoint-wasm`](https://docs.rs/setpoint-wasm) and [`setpoint-module`](https://docs.rs/setpoint-module) | Run and verify digest-pinned WebAssembly components. |
| [`cargo-setpoint`](https://crates.io/crates/cargo-setpoint) and [`setpoint-daemon`](https://docs.rs/setpoint-daemon) | Scaffold and build components, then run them through a local durable host. |

## Further reading

- [Workspace examples](https://github.com/ztripez/setpoint/blob/main/docs/examples.md) for a SQLite-backed file replica and a parent/job lifecycle.
- [Database setup and migration](https://github.com/ztripez/setpoint/blob/main/docs/database-backplane.md) for persistent applications.
- [Reliability evidence](https://github.com/ztripez/setpoint/blob/main/docs/reliability.md) for recovery scenarios and their coverage limits.

## License

Use Setpoint under either the [MIT license](https://github.com/ztripez/setpoint/blob/main/LICENSE-MIT) or the [Apache License 2.0](https://github.com/ztripez/setpoint/blob/main/LICENSE-APACHE).
