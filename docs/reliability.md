# Reliability evidence

The reliability pass started from MVP commit `e0d65ac`. Two failures were reproduced with regression tests before changing the implementation.

## Confirmed failures and fixes

**Cancelled SQLite writes lost local notifications.** A blocking worker could commit after its async caller was aborted, but notification delivery happened in that caller after the await. The same connection's `data_version` polling could not recover its own missed write. Primary revision scans could eventually recover primary changes; a related controller had no corresponding revision change to discover. Resource creation and mutation now publish notifications from the committing worker.

The tests pause serialization inside the database worker, abort the caller, release the worker, and verify both committed state and the matching watch notification. Both create and mutation tests failed before the fix with `committed write lost its wakeup after caller cancellation`.

**A failed controller delayed stopping its peers.** The controller awaited its own active reconciliation before returning a fatal watch error to the runtime. A stuck reconciliation therefore prevented the runtime from signalling peers. The controller now cancels the shared token before draining its work. The regression holds one reconciliation open, injects a watch error, and verifies the peer has stopped while the failed controller is still draining. Before the fix it failed with `peer remained running during failure drain`.

## Exercised boundaries

| Evidence | What it verifies |
| --- | --- |
| [SQLite failures](../tests/sqlite_failures.rs) | Caller cancellation preserves committed wakeups; a rejected database update leaves the original resource intact and emits no change. |
| [Process crashes](../tests/process_crash.rs) | An actual child process is killed after finalizer registration, after external file creation before status, and after unlink before finalizer removal. Fresh processes recover and complete cleanup; an offline spec edit supersedes the interrupted write. Unix runs verify SIGKILL. |
| [Competing writers](../tests/status_writers.rs) | Two controllers read the same revision, one status write conflicts, and a fresh reconciliation preserves both observations. Runs against both stores. |
| [Store contract](../tests/store_contract.rs) | Registration versus deletion and concurrent finalizer removals preserve revision and cleanup requirements. Runs against both stores. |
| [Silent watch](../src/runtime/controller_tests.rs) | With all notifications withheld, a periodic revision scan observes a changed spec. Uses paused Tokio time. |
| [Runtime](../tests/runtime.rs) | A fatal watch failure signals peers before draining held work, alongside existing scheduling and shutdown cases. |
| [Parent/job](../tests/parent_job.rs) | Two controllers coordinate through typed resources; changed intent removes old work, restart adopts the current job, and deleting a pending request removes its job and schedule. Runs against both stores; a separate case covers creation before parent status is recorded. |

The [parent/job example](../examples/parent_job.rs) demonstrates application-owned relationships and persisted work phases without adding domain concepts to the kernel. Its artificial delay represents pending work; it does not launch an external worker.

These checks cover selected process and transaction boundaries. They do not establish power-loss durability, exactly-once external effects, multi-runtime safety, or distributed ownership. Parent/job restart tests restart the runtime over existing store handles; the process-crash test separately reopens SQLite in fresh processes. Reconciliation and cleanup remain repeatable application responsibilities.

## Progress writes and retry backoff (2026-09-28)

ARR's HTTP acquisition test reproduced 251 failed requests in 400 ms on Setpoint
`565e5f0`: every attempt saved progress, then a checksum error, and its own primary
watch notifications overrode exponential backoff. A domain-independent regression
in [`self_writes.rs`](../tests/self_writes.rs) reproduced a second attempt at 0 ns
instead of the requested one-second delay. Both failed states were observed before
changing the runtime.

The runtime now acknowledges a pass's own committed status revisions and persists
the latest acknowledged revision with its schedule. It still responds to external
primary edits, related-resource changes, and its own spec/lifecycle mutations.
Regression cases cover backoff, saved-revision restart, external interruption of
the delay, related wakeups during an active pass, and a spec edit followed by a
status write. ARR retains the HTTP request-count acceptance case.

## SQLite resource watch isolation (2026-10-04)

An ARR history-write fault exposed repeated retries despite exponential backoff.
SQLite's database-wide `data_version` changed when retry schedules were saved;
other typed handles emitted resyncs even though their resources were unchanged.
Related watches then preempted the failing controller's retry deadline.

Three isolated regressions reproduced notifications caused by schedule writes,
history writes and another resource kind. A controller-level regression reproduced
nine attempts in two seconds with no relevant resource changes. Watches now compare
canonical resource identities and revisions before emitting a cross-connection
resync. Local notifications acknowledge only their own identity, preserving
concurrent external changes to other resources.

[Watch isolation tests](../tests/sqlite_watch_scope.rs) verify those exclusions,
external create/update/delete, local acknowledgement and concurrent external
changes. The [runtime regression](../tests/sqlite_watch_scope/runtime.rs) checks
that saving a retry schedule cannot sustain immediate retries through a related
watch. The change adds no schema migration or application-specific behavior.
