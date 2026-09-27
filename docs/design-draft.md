# Setpoint

**Status:** Draft  
**Working version:** 0.1  
**Language:** Rust

## 1. Summary

Setpoint is an embeddable Rust framework for building systems around **declarative state and continuous reconciliation**.

Applications define resources containing desired state and observed state. Controllers observe those resources and repeatedly reconcile the actual system toward the desired state.

Setpoint provides the control-plane mechanics:

- resource state
- intent/state mutation
- reconciliation
- watches and events
- scheduling and requeueing
- lifecycle and finalizers
- status and conditions
- concurrency and ownership guarantees

Setpoint deliberately does **not** understand the application domain.

A media orchestrator may understand albums, episodes and files. An infrastructure application may understand machines or services. Setpoint only understands resources, state transitions and reconciliation.

---

# 2. Motivation

Many stateful applications are implemented as imperative workflows:

```text
do A
then B
wait for C
call D
retry E
clean up F
```

This works until:

- operations fail halfway through
- external state changes independently
- processes restart
- multiple subsystems interact
- users change their intent while work is in progress
- cleanup must happen reliably
- work must be retried or resumed

A reconciliation model instead asks:

```text
What state should exist?

What state exists now?

What must change to close the gap?
```

Controllers can repeatedly answer that question.

The model has been proven extensively by Kubernetes, but the useful abstraction is much broader than Kubernetes itself.

Setpoint extracts that model into a small embeddable Rust framework.

---

# 3. Relationship to `kube-runtime`

Rust already has a mature implementation of many of the mechanics Setpoint needs in `kube-runtime`.

Its architecture is extremely close to Setpoint's intended design:

- reconciliation controllers
- resource watches
- reflectors
- reconciliation queues
- deduplication
- delayed requeueing
- retry policies
- finalizers
- events
- controller shutdown and recovery behavior

This similarity should be treated as an advantage rather than something Setpoint needs to reinvent for originality's sake.

However, `kube-runtime` is intentionally built around Kubernetes resources and Kubernetes APIs. Its central abstractions depend on Kubernetes-specific resource metadata, API semantics and client types.

Setpoint has a different boundary:

> **The reconciliation runtime is general-purpose; Kubernetes is only one possible domain.**

Therefore:

**Setpoint must not depend on `kube-runtime`.**

Doing so would couple the framework's fundamental data model and runtime semantics to Kubernetes even when Kubernetes is not involved.

Instead, `kube-runtime` should be treated as:

- a reference architecture
- a source of battle-tested implementation patterns
- a source of algorithms and runtime behavior worth reusing
- an implementation to compare Setpoint semantics against

Where practical, Setpoint should borrow or adapt proven implementation approaches rather than independently rediscovering them.

Direct code reuse is acceptable where appropriate, subject to upstream licensing and attribution requirements.

The goal is not to produce a novel reconciliation runtime.

The goal is to extract the useful control-plane model from its Kubernetes-specific data boundary.

A useful shorthand is:

> **Setpoint is conceptually close to `kube-runtime` with the Kubernetes resource model removed.**

Any divergence from mature `kube-runtime` behavior should have a reason.

At the same time, Setpoint must resist importing Kubernetes concepts merely because Kubernetes has them.

The question should always be:

> Is this required by reconciliation systems generally, or is it required because Kubernetes is a distributed cluster orchestrator?

Only the former belongs in Setpoint by default.

---

# 4. Design Principle

The central rule of Setpoint is:

> **State is authoritative. Reconciliation is repeatable. Work is derived from state.**

Controllers do not orchestrate each other directly.

They observe resources, perform or request work, and update resources.

Coordination happens through shared state rather than through chains of RPC calls.

---

# 5. Goals

Setpoint should provide:

## Declarative resources

Applications define typed resources containing:

- metadata
- desired state (`spec`)
- observed state (`status`)

## Reconciliation

Controllers receive resources and attempt to move the world toward their desired state.

Reconciliation must be safe to repeat.

## Persistent lifecycle

Resources survive process restarts.

Deletion is a state transition rather than an immediate disappearance.

## Watches

Changes to resources can wake interested controllers.

## Scheduling

Controllers can request future reconciliation without maintaining their own timers.

## Events

Applications and controllers can publish human-readable or machine-readable events describing meaningful activity.

## Conditions

Resources can expose meaningful high-level state such as:

```text
Ready
Progressing
Degraded
Blocked
```

## Finalizers

Controllers can participate in resource teardown before physical deletion.

## Storage abstraction

The reconciliation runtime must not depend on a particular database.

Initial implementations should target:

- in-memory
- SQLite

PostgreSQL should remain possible without redesigning the API.

## Embeddability

Setpoint runs inside an application.

It should not require:

- Kubernetes
- etcd
- Redis
- Kafka
- a message broker
- a separate daemon

---

# 6. Non-goals

Setpoint is **not**:

- a Kubernetes implementation
- a distributed container scheduler
- a generic workflow/DAG engine
- an actor framework
- an event-sourcing framework
- a service mesh
- an RPC framework
- a plugin framework
- an application server
- a database abstraction layer

Setpoint may integrate with those concepts where useful, but should not grow into them.

---

# 7. Core Resource Model

A resource has three primary parts:

```rust
Resource {
    metadata,
    spec,
    status,
}
```

Conceptually:

```yaml
metadata:
  uid: "..."
  name: example
  generation: 7
  revision: 18
  deletionTimestamp: null
  finalizers: []

spec:
  desired: ...

status:
  observedGeneration: 7
  conditions: []
```

## Metadata

The core metadata model should contain only framework-level information.

Candidate fields:

```rust
struct Metadata {
    uid: ResourceId,
    name: Option<String>,

    generation: u64,
    revision: u64,

    created_at: DateTime,
    updated_at: DateTime,

    deletion_timestamp: Option<DateTime>,

    finalizers: Vec<Finalizer>,
}
```

Additional domain metadata belongs to application-defined resources.

---

# 8. Generation and Revision

`generation` represents changes to desired state.

```text
spec changed
    ↓
generation++
```

Status updates do not increment generation.

Controllers record which generation they have reconciled:

```text
status.observed_generation
```

This allows the system to distinguish:

```text
desired generation:   12
observed generation:  11
```

from:

```text
desired generation:   12
observed generation:  12
```

`revision` represents any successful mutation of the stored resource and exists primarily for optimistic concurrency.

---

# 9. Store

Setpoint exposes a resource store abstraction.

Initial conceptual interface:

```rust
trait Store<R> {
    async fn get(...);
    async fn list(...);

    async fn create(...);

    async fn update_spec(...);
    async fn patch_status(...);

    async fn delete(...);

    fn watch(...);
}
```

The exact Rust API should be driven by implementation experience rather than fixed prematurely.

## Store guarantees

The store owns these invariants.

### Spec mutation

```text
generation++
revision++
```

### Status mutation

```text
generation unchanged
revision++
```

### Delete request with finalizers

```text
deletion_timestamp = now
resource remains
```

### Delete request without finalizers

```text
resource is removed
```

### Finalizer completion

When:

```text
deletion_timestamp != null
AND
finalizers.empty()
```

the store may physically remove the resource.

---

# 10. Controllers

A controller reconciles one or more resource kinds.

Conceptually:

```rust
trait Reconciler<R> {
    async fn reconcile(
        &self,
        resource: Resource<R>,
        context: &Context,
    ) -> Result<Action, Error>;
}
```

Controllers must assume reconciliation can occur:

- multiple times
- after restart
- after partial failure
- after external state changed
- after another controller changed related state

Reconciliation therefore needs to be idempotent at the semantic level.

---

# 11. Reconciliation Actions

A reconcile operation returns scheduling intent rather than directly controlling the runtime.

Initial action model:

```rust
enum Action {
    AwaitChange,
    RequeueAfter(Duration),
    RequeueNow,
}
```

`AwaitChange` means the controller expects resource or dependency changes to wake it.

`RequeueAfter` is useful when observing external systems or waiting for something that cannot emit a watch event.

`RequeueNow` allows reconciliation to continue without recursion.

---

# 12. Reconciliation Queue

Setpoint maintains a work queue for each controller.

The queue should:

- deduplicate resource keys
- support delayed scheduling
- avoid uncontrolled concurrent reconciliation of the same resource
- retry failed reconciliation according to controller/runtime policy
- survive temporary bursts of changes

A resource changed ten times before reconciliation does not require ten reconciliations.

It requires reconciliation against the latest state.

Conceptually:

```text
watch event
     │
     ▼
controller queue
     │
 deduplicate
     │
     ▼
latest resource
     │
     ▼
 reconcile
```

The queue and scheduler are areas where `kube-runtime` should be studied closely before creating new implementations.

---

# 13. Watches

Stores expose changes as a stream.

Conceptually:

```rust
enum WatchEvent<R> {
    Added(R),
    Modified(R),
    Deleted(ResourceId),
}
```

Controllers may watch:

- their primary resource
- related resources
- resources owned by another subsystem

A watch should primarily act as a **wake-up mechanism**.

Controllers must still read authoritative state before reconciliation.

No correctness requirement should depend on receiving every transient event.

This distinction mirrors one of the strongest properties of reconciliation systems:

> missed notifications may delay convergence, but must not corrupt state.

---

# 14. Events

Events are different from resource watches.

A watch communicates:

> Something changed; reconciliation may be required.

An event communicates:

> Something meaningful happened.

Examples:

```text
AcquisitionStarted
ProviderUnavailable
ArtifactImported
FinalizerFailed
```

Events should support:

- structured type/reason
- human-readable message
- source/controller
- resource reference
- timestamp
- optional structured data

Events are useful for:

- activity history
- debugging
- UI notifications
- observability

Events must **not** become the authoritative state model.

---

# 15. Conditions

Resources should have a reusable condition model.

Conceptually:

```rust
struct Condition {
    type_: String,
    status: ConditionStatus,
    reason: Option<String>,
    message: Option<String>,

    observed_generation: Option<u64>,
    last_transition_time: DateTime,
}
```

Possible states:

```rust
enum ConditionStatus {
    True,
    False,
    Unknown,
}
```

Setpoint defines the mechanism.

Applications define condition meanings.

Example:

```yaml
conditions:
  - type: Ready
    status: false
    reason: MissingArtifact

  - type: Progressing
    status: true
    reason: AcquisitionRunning
```

Conditions represent current state.

Events represent historical occurrences.

---

# 16. Finalizers

Finalizers allow controllers to participate in deletion.

Normal lifecycle:

```text
resource exists
      │
 DELETE intent
      ▼
deletion_timestamp set
      │
      ▼
controllers reconcile deletion
      │
      ▼
cleanup external state
      │
      ▼
remove finalizer
      │
      ▼
resource disappears
```

A controller adding a finalizer accepts responsibility for eventually removing it.

Finalizer handling must remain explicit and visible.

Setpoint should not silently perform controller-specific cleanup.

The behavior and failure semantics of `kube-runtime` finalizer handling should be used as a reference, while keeping the implementation independent of Kubernetes APIs.

---

# 17. Ownership and Relationships

Resources need a lightweight way to express relationships.

At minimum:

```rust
ResourceRef {
    kind,
    uid,
}
```

Setpoint may later support ownership semantics such as:

```text
owner → dependent
```

but automatic cascading behavior should not be introduced until required by real consumers.

Relationships are application concepts unless the runtime needs them for lifecycle correctness.

---

# 18. Intent

Setpoint does not need a separate universal `Intent` object.

An intent is fundamentally:

> a mutation of desired state.

For most applications:

```text
API request
UI action
automation
external integration
       │
       ▼
 mutate spec
       │
       ▼
 generation changes
       │
       ▼
 reconciliation
```

Applications may define explicit intent resources when the operation itself has useful lifecycle or audit semantics.

Setpoint should not require them.

---

# 19. Long-running Work

Long-running operations should generally be represented as state.

For example:

```text
Resource
   │
   ▼
Job resource
   │
   ▼
Worker/controller
   │
   ▼
Job status
   │
   ▼
parent reconciliation
```

Setpoint should not hide long-running work inside an in-memory reconcile future.

A reconcile operation should normally be relatively short and restartable.

---

# 20. Error Handling

Controller errors do not mutate desired state.

The runtime should support configurable retry policy.

Conceptually:

```rust
trait ErrorPolicy<E> {
    fn on_error(&self, error: &E) -> RetryAction;
}
```

Possible responses:

```text
retry immediately
retry with backoff
retry after fixed delay
await another change
stop retrying
```

Applications may additionally express failure through resource conditions.

Runtime errors and domain failure state are separate concepts.

`kube-runtime` retry and error-policy behavior should be examined before defining incompatible semantics.

---

# 21. Concurrency

Initial Setpoint should assume:

```text
one logical controller runtime
```

Multiple worker tasks inside a process are allowed.

The runtime guarantees that a particular controller/resource pair is not reconciled concurrently unless explicitly enabled.

Distributed reconciliation is a future capability.

The API must avoid making distributed operation impossible, but distributed leases and leader election are not MVP requirements.

---

# 22. Persistence

## In-memory store

Used for:

- tests
- examples
- ephemeral applications

## SQLite store

The first durable store.

It should support:

- resource persistence
- optimistic revision checks
- watches
- scheduled reconciliation
- events
- restart recovery

SQLite should be treated as a first-class production backend, not merely a development substitute.

## PostgreSQL

Potential future backend for applications requiring distributed controllers.

---

# 23. Runtime Recovery

After process restart, Setpoint must be able to reconstruct reconciliation work from persistent state.

Correctness cannot depend on an in-memory queue surviving.

At startup, controllers should be able to rescan relevant resources and rebuild their queues.

This follows the core principle:

> queues are optimisation; state is truth.

---

# 24. Observability

Setpoint should expose useful structured runtime information.

At minimum:

- reconciliation duration
- reconciliation count
- reconciliation errors
- queue depth
- retry count
- scheduled work
- controller name
- resource identifiers

Instrumentation should integrate naturally with Rust's `tracing` ecosystem.

Metrics exporters are outside core scope.

---

# 25. Application Integration

An application defines:

```text
resource types
controllers
domain rules
external integrations
UI/API
```

Setpoint provides:

```text
resource lifecycle
storage
watching
reconciliation
scheduling
events
conditions
finalization
```

Example:

```text
┌───────────────────────────────┐
│       Media Orchestrator      │
│                               │
│ Series       Album      File  │
│    │           │          │   │
│ controllers / domain logic    │
└───────────────┬───────────────┘
                │
          Setpoint runtime
                │
     ┌──────────┼──────────┐
     │          │          │
   Store      Queue      Events
```

Setpoint itself contains no knowledge of media.

---

# 26. Proposed Crate Structure

Initial structure:

```text
setpoint
```

Convenience/meta crate.

```text
setpoint-core
```

Contains:

- resource model
- metadata
- conditions
- actions
- identifiers
- traits

```text
setpoint-runtime
```

Contains:

- controllers
- queues
- scheduler
- watch handling
- retry logic
- runtime

```text
setpoint-store-memory
```

In-memory implementation.

```text
setpoint-store-sqlite
```

SQLite implementation.

This split is provisional.

Avoid creating crates merely for architectural aesthetics.

---

# 27. MVP

The first useful Setpoint release should support:

## Resources

- typed `spec`
- typed `status`
- metadata
- generation
- revision
- deletion timestamp
- finalizers

## Store

- CRUD
- independent spec/status updates
- optimistic concurrency
- watches

## Runtime

- controller registration
- reconciliation queue
- deduplication
- delayed requeue
- retry/backoff
- restart rescan

## Lifecycle

- deletion intent
- finalization
- physical deletion

## State reporting

- conditions
- events

## Backends

- memory
- SQLite

Nothing distributed is required.

---

# 28. MVP Acceptance Test

A minimal demonstration application should prove the entire lifecycle.

Example resource:

```yaml
kind: FileReplica

spec:
  source: /input/example.txt
  destination: /library/example.txt

status:
  observedGeneration: 3
  conditions:
    - type: Ready
      status: true
```

A controller should:

1. observe the resource
2. create/update the destination
3. update status
4. remain stable when reconciled repeatedly
5. detect external deletion of the destination
6. restore it
7. react to a changed destination in `spec`
8. clean the old resource during deletion using a finalizer
9. survive a Setpoint process restart at every intermediate stage

If this requires application-specific orchestration machinery outside the controller, the framework is missing something.

---

# 29. Reference Consumer

The first serious reference consumer will be a **media orchestration system**.

It is intentionally useful because it stresses:

- multiple resource types
- external providers
- long-running operations
- filesystem state
- asynchronous downloads
- metadata changes
- dependency relationships
- cleanup
- human intent changing during processing

However:

> Setpoint design decisions must remain defensible without reference to media.

If a concept only makes sense for the media application, it belongs in the media application.

---

# 30. Architectural Constraints

The following should require strong justification before entering Setpoint core:

- generic DAG execution
- distributed locking
- leader election
- event sourcing
- arbitrary plugin loading
- scripting
- schema registries
- message brokers
- remote controller protocols
- Kubernetes compatibility
- automatic dependency graphs
- cascading ownership
- admission controllers
- policy engines

Setpoint should remain small enough that its reconciliation semantics can be understood without learning an ecosystem.

Likewise, Kubernetes concepts should not enter Setpoint merely because they already exist in `kube-runtime`.

Existing implementations should be mined aggressively for proven mechanics while keeping the conceptual boundary deliberately smaller.

---

# 31. Implementation Philosophy

Setpoint is not an exercise in greenfield reinvention.

Where `kube-runtime` or other reconciliation systems already contain mature solutions to problems such as:

- queue deduplication
- delayed scheduling
- controller shutdown
- watch restart behavior
- error backoff
- finalizer handling
- reflector semantics

those implementations should be studied first.

Possible outcomes include:

```text
reuse algorithm
adapt implementation
port implementation
simplify implementation
reject as Kubernetes-specific
```

Writing an entirely new implementation should not be the default merely because Setpoint is a new crate.

At the same time:

> **No dependency should dictate Setpoint's resource model.**

The framework owns its own minimal resource and store abstractions.

---

# 32. Guiding Heuristics

When deciding whether functionality belongs in Setpoint:

## Ask:

> Does every reconciliation-based application need this?

If yes, it may belong in Setpoint.

## Otherwise ask:

> Can this be represented as a resource and controller?

If yes, it probably should be.

## And finally:

> Is the runtime becoming responsible for domain decisions?

If yes, the abstraction boundary has probably been crossed.

When considering something found in Kubernetes:

> Would this exist if Kubernetes only managed one embedded application on one machine?

If not, it probably does not belong in Setpoint's initial core.

---

# 33. Working Definition

> **Setpoint is an embeddable Rust control-plane runtime for applications built around desired state, observed state and reconciliation.**

Its job is to keep resources moving toward their declared setpoints while preserving lifecycle, persistence and observability.

It does not decide what those setpoints mean.