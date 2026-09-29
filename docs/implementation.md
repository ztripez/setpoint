# Implementation decisions

The original proposal is preserved in [design-draft.md](design-draft.md). This document records the choices made for the working 0.1 API.

## Scope and module boundary

One `setpoint` crate provides `model`, `store`, and `runtime` modules. SQLite is feature-gated and optional. The resource/store boundary is a public object-safe trait, so another backend can implement the same atomic lifecycle and notification semantics. Separate core/runtime/backend crates can be extracted when consumers need them; they do not provide an immediate benefit to this MVP.

The Cargo workspace also contains the [`setpoint-media` reference consumer](../consumers/media/README.md). It depends on the public Setpoint API and owns its media item/import job models, filesystem rules, and CLI. The root package remains the default workspace member so core builds without SQLite are still independently checked. Workspace validation also builds and tests the consumer with SQLite.

The [ARR project direction](arr-project.md) describes a larger application using Setpoint, with media contracts and implementations owned by that project. Working application cases should identify framework gaps; a generic regression case in Setpoint and the corresponding ARR acceptance case should justify and verify each framework change.

`Resource<S>` is the canonical resource representation in memory and in SQLite JSON records. `S: ResourceSpec` declares a stable kind discriminator and its typed observed-data payload. `Status<S::Status>` owns the common condition and observed-generation fields. There are no separate backend DTOs or domain-specific types in the framework.

One shared transition function owns generation, revision, status validation, finalizers, and deletion semantics. Backends provide the atomic boundary: a short async mutex in memory and an immediate SQLite transaction on a blocking worker. Resource metadata is only writable through these transitions.

## Future package distribution

[The package-layer direction](package-layer.md) records OCI artifacts as a candidate for future extension distribution, with `oci-client` and `oci-spec` to be evaluated when that layer is designed. Package manifests, content identity, compatibility, and registry transport belong above the kernel. The existing resource/controller boundary provides the preparation needed now; no OCI dependencies or package types are added to the kernel. The separate [WASM prototype](../consumers/wasm-labels/README.md) loads pinned local components without changing the kernel.

## Upstream study

The following kube-runtime 4.2.0 sources were examined before implementation. These are architectural references; no upstream source code was copied and no kube/Kubernetes dependency is included.

| Reference | Behavior retained | Deliberate adaptation |
| --- | --- | --- |
| [Scheduler](https://github.com/kube-rs/kube/blob/4.2.0/kube-runtime/src/scheduler.rs) | Deduplicate keys and retain the earliest deadline | A `BTreeSet` and key index avoid duplicate heap entries and dependency-specific timer limits. Out-of-range schedules return errors. |
| [Runner](https://github.com/kube-rs/kube/blob/4.2.0/kube-runtime/src/controller/runner.rs) | Hold requests for active keys; bound concurrent work | Tokio tasks plus a set of active identities; pending active keys do not block unrelated work. |
| [Controller/applier](https://github.com/kube-rs/kube/blob/4.2.0/kube-runtime/src/controller/mod.rs) | Reconciler returns scheduling intent; an error policy determines retries; shutdown drains work | Read the authoritative store before each call. Persist delayed work and use stable named controller registration. |
| [Finalizer](https://docs.rs/kube-runtime/4.2.0/kube_runtime/finalizer/fn.finalizer.html) | Register before external work; cleanup must tolerate partial application and repetition | Explicit store mutations and controller-owned cleanup, without Kubernetes API or patch types. |

The indexed ordered queue is appropriate for one embedded runtime: insertion/removal is logarithmic in pending keys, and selection skips active keys. Storage may contain many resources, but notifications never create an unbounded number of entries for one identity. There is no debounce that can postpone a constantly changing resource indefinitely.

## Notifications and recovery

A watch is a wakeup mechanism, not a durable event log. Memory uses a bounded broadcast buffer. SQLite uses local notifications and polls `PRAGMA data_version` every 250 ms for writes through separate connections. Such writes produce `Resync` rather than fabricated per-resource events. There is no background watcher task left running after the stream is dropped.

SQLite publishes local resource notifications inside the blocking database worker, after a successful commit and before releasing the connection lock. Cancelling the async caller cannot interrupt this step after a started operation commits. Failed transactions publish no resource notification. This matters because a connection's `data_version` does not detect its own writes.

Controllers subscribe before their initial snapshot. They rescan on lag/resync and periodically compare revisions even if no notifications arrive. Unchanged resources are not periodically requeued; applications use `RequeueAfter` to inspect external systems. Related-watch resyncs requeue all primaries to handle missed relationship deletions.

`Controller::watches_all` also requeues every primary for ordinary related changes. The parent/job example needs this because a job's parent is stored in its spec and cannot be recovered from a deleted job's reference alone. A full scan avoids introducing a second relationship model for this small example. Larger collections should use an application-owned mapping with `watches`; the kernel supplies neither an ownership graph nor a generic job engine.

A saved schedule includes the revision acknowledged by the attempt, including its own completed status writes through the supplied store. Buffered notifications from those writes do not preempt its selected deadline. External primary changes, related triggers, and the controller's own spec/lifecycle edits still request another pass. An offline spec/status/lifecycle update overrides the saved deadline on startup. Live timing uses Tokio's monotonic clock; persisted UTC deadlines are converted at restart, with overdue work running immediately. Applications should maintain a reasonable system clock.

`AwaitChange` removes timer state; the next startup scan still visits the resource. An interrupted attempt retains a due schedule or has no schedule, both of which cause recovery work. The runtime does not promise exactly-once external effects. Reconciliation and cleanup must be repeatable.

## Failure and ownership contracts

Every mutation checks the expected revision, including no-ops. Distinct controllers may reconcile the same resource concurrently; their writes must resolve revision conflicts. The guarantee is per named controller/resource pair, within one runtime. Duplicate controller names are rejected. Running another runtime under the same identity is unsupported, even in another process; this MVP has no distributed lease.

Reconciliation errors are traced and passed to the typed application's policy. Storage/watch failures and panics stop the runtime with an error instead of continuing against uncertain state. A failed controller signals the shared cancellation token before draining its own active work, so slow reconciliation cannot delay the stop signal to peers. A shutdown waits for active reconciliations and persists their results. Hosts requiring forced shutdown can drop/abort the runtime future and recover from storage on restart; already-started blocking SQLite operations may still finish.

Finalizers are application promises. The store prevents physical deletion while any remain, but does not know whether cleanup succeeded. Only the controller can decide to remove its finalizer. Spec edits and new finalizers are rejected after deletion intent, making teardown monotonic. Status changes remain permitted so cleanup can checkpoint progress.

Event records are append-only observations, survive resource deletion, and do not drive correctness. `Mutation::StatusWithEvent` makes one status replacement and its event atomic,
under the memory-store lock or in the SQLite mutation transaction. Validation,
revision conflicts, and event insertion errors leave both unchanged. Own status
revisions remain acknowledged by the runtime. A status no-op can still append
history without a resource notification. Standalone `emit` remains independent.
Neither API makes event insertion atomic with external effects, so an interrupted
controller can still omit an activity message about uncheckpointed external work. Resource status contains the durable progress needed for convergence.

## SQLite format and limits

Schema version 1 uses `resources`, `events`, and `schedules` tables. Resources are keyed by `(kind, uid)`; schedules by `(kind, controller, uid)`. Event IDs are unique and events preserve insertion order. Foreign keys remove pending schedules when resources disappear. Unknown database schema versions fail at open; there is no speculative legacy compatibility layer.

SQLite is opened with WAL, FULL synchronous commits, foreign keys, and a five-second busy timeout. Each handle serializes its connection operations inside `spawn_blocking`; independent handles coordinate through SQLite transactions. JSON preserves unsigned resource counters without narrowing them to SQLite integers. The backend needs a dedicated Setpoint database and uses SQLite's bundled library.

There is no event pruning API or list pagination in this MVP. Typed payload migrations, indexing domain fields, multi-resource transactions, distributed operation, and external-file atomic publication are outside this implementation. They are not emulated with silent fallbacks.

The runtime wraps only the store supplied to each reconciliation to record committed
status revisions for that primary. It defers classification of primary notifications
received during the pass until the pass returns, closing the race where a watch
arrives before `mutate` returns. Related triggers keep their own queue entries.
The wrapper forwards all storage operations to the original store and does not
change persisted resource or event formats. A separately held store handle remains
an external writer.


## Optional daemon and module boundary

`setpoint-server` registers existing typed stores behind a generic client interface,
shared by HTTP and application CLI operations. Async admission validates and
normalizes the canonical spec before mutation. It
serializes canonical `Resource<S>` values and exposes desired-spec replacement and
deletion with required revision checks. Status/finalizers remain controller-owned.
SSE wraps store watches as invalidation/resync hints, installing watches before its
initial resync; clients reread authoritative state on reconnect or loss. Stream
failure is explicit and shutdown cancels open subscriptions.

ARR embeds this transport for its native modules, including kind descriptions,
spec schemas, nested errors, filtered history, and optional frontend serving.

The standalone `setpoint-daemon` runtime owns a SQLite-backed pure WASM invocation kind. The catalog
is operator-configured, admission pins component identity, and every run checks
bytes again. Status and activity commit atomically. Bundle descriptors and
verification are canonical in `setpoint-module`, shared with `cargo-setpoint`.
Neither dependency enters the kernel. The daemon adds local advisory process
ownership and bounded HTTP/runtime draining, without changing the embedded runtime's
ownership or persistence contracts. See [the daemon contract](../daemon/README.md).
