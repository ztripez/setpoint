//! @locus component: setpoint.store
//! @locus depends: setpoint.model

//! Storage contracts and implementations. Every mutation uses optimistic concurrency.

mod batch;
mod related;
pub use related::{CommitResult, CommittedBatch, RelatedBatch};
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(all(feature = "sqlite", feature = "postgres"))]
pub use postgres::MigrationSummary;
#[cfg(feature = "postgres")]
pub use postgres::{PostgresDatabase, PostgresOwnership, PostgresStore};
mod memory;
pub use batch::SpecWrite;
mod mutation;
#[cfg(feature = "sqlite")]
mod sqlite;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};

use crate::{Event, Resource, ResourceId, ResourceRef, ResourceSpec, Status};

pub use memory::MemoryStore;
#[cfg(feature = "sqlite")]
pub use sqlite::SqliteStore;

/// Storage failure. Conflicts require rereading authoritative state before retrying.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The resource no longer exists.
    #[error("resource {0} does not exist")]
    NotFound(ResourceId),
    /// Another writer committed first, including during a no-op request.
    #[error("resource {uid}: revision conflict (expected {expected}, actual {actual})")]
    Conflict {
        /// Resource whose revision changed.
        uid: ResourceId,
        /// Revision supplied by the caller.
        expected: u64,
        /// Current stored revision.
        actual: u64,
    },
    /// Desired state and new finalizers are frozen once deletion starts.
    #[error("resource {0} is being deleted")]
    Deleting(ResourceId),
    /// The request violates a documented storage invariant.
    #[error("invalid storage request: {0}")]
    Invalid(String),
    /// Counters cannot advance without losing information.
    #[error("resource generation or revision overflow")]
    CounterOverflow,
    /// A serialized resource or event could not be encoded or decoded.
    #[error("serialization failed: {0}")]
    Serialization(#[from] serde_json::Error),
    /// `SQLite` reported a database error.
    #[cfg(feature = "sqlite")]
    #[error("SQLite failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// `PostgreSQL` reported a database or connection error.
    #[cfg(feature = "postgres")]
    #[error("PostgreSQL failed: {0}")]
    Postgres(#[from] sqlx::Error),
    /// A database worker panicked or was cancelled.
    #[cfg(feature = "sqlite")]
    #[error("database worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),
    /// A shared `SQLite` version poll failed; the source retains the database error.
    #[cfg(feature = "sqlite")]
    #[error("shared database watch failed: {0}")]
    Watch(#[source] std::sync::Arc<StoreError>),
    /// A previous database worker panicked while holding the connection.
    #[cfg(feature = "sqlite")]
    #[error("database connection mutex was poisoned")]
    Poisoned,
}

/// An atomic resource mutation. Metadata cannot be replaced by a caller.
#[derive(Clone, Debug)]
pub enum Mutation<S: ResourceSpec> {
    /// Replace desired state; equality is a no-op and does not advance generation.
    Spec(S),
    /// Replace observations independently of desired state.
    Status(Status<S::Status>),
    /// Replace observations and append one historical event in the same commit.
    ///
    /// The event must refer to this resource. Invalid status, stale revisions,
    /// invalid events, or duplicate event IDs commit neither part. An unchanged
    /// status still appends the event without changing the resource revision or
    /// publishing a resource notification. This is not an idempotent retry API:
    /// after an uncertain result, reread state/history before retrying.
    StatusWithEvent {
        /// Complete replacement observations, subject to normal status validation.
        status: Status<S::Status>,
        /// Historical entry to append atomically with the observations.
        event: Event,
    },
    /// Register a cleanup obligation before performing external work.
    AddFinalizer(String),
    /// Complete a cleanup obligation; may physically delete the resource.
    RemoveFinalizer(String),
    /// Request deletion, or remove immediately if there are no finalizers.
    Delete,
}

/// A notification that should cause consumers to read authoritative state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchEvent {
    /// A new resource exists.
    Added(ResourceRef),
    /// A resource's stored revision changed.
    Modified(ResourceRef),
    /// A resource was physically removed.
    Deleted(ResourceRef),
    /// Notifications may have been missed; list authoritative state again.
    Resync,
}

/// A bounded, lossy notification stream with explicit resync and error signals.
pub type Watch = BoxStream<'static, Result<WatchEvent, StoreError>>;

/// Durable delayed work for a particular controller and resource.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schedule {
    /// Resource to reread when due.
    pub uid: ResourceId,
    /// Revision acknowledged by the pass, including its own completed status writes.
    /// A later revision overrides the deadline during startup recovery.
    pub revision: u64,
    /// Earliest intended retry time, in UTC.
    pub due_at: DateTime<Utc>,
    /// Consecutive reconciliation failures; reset after success.
    pub failures: u32,
}

/// Authoritative storage for one kind. Implementations must make mutations atomic.
///
/// Subscribe before listing. A watch emits an initial `Resync`, reports lag as
/// `Resync`, and must never imply that every intermediate revision was delivered.
/// No-op writes check the revision but do not emit notifications or change counters.
/// Names are optional labels, not unique lookup keys. Event history outlives deletion.
#[async_trait]
pub trait Store<S: ResourceSpec>: Send + Sync + 'static {
    /// Fetch a fresh snapshot.
    /// # Errors
    /// Returns backend or decoding failures. Absence is `Ok(None)`.
    async fn get(&self, uid: ResourceId) -> Result<Option<Resource<S>>, StoreError>;
    /// List snapshots of all resources of this kind, including those being deleted.
    /// # Errors
    /// Returns backend or decoding failures.
    async fn list(&self) -> Result<Vec<Resource<S>>, StoreError>;
    /// Create a resource at generation/revision one with default observations.
    /// # Errors
    /// Returns validation, serialization, or backend failures.
    async fn create(&self, spec: S, name: Option<String>) -> Result<Resource<S>, StoreError>;
    /// Apply a mutation against exactly `expected_revision`.
    ///
    /// `Ok(None)` means physical deletion. A missing resource is an error.
    /// # Errors
    /// Returns conflicts, missing resources, invalid mutations, or backend failures.
    async fn mutate(
        &self,
        uid: ResourceId,
        expected_revision: u64,
        mutation: Mutation<S>,
    ) -> Result<Option<Resource<S>>, StoreError>;
    /// Atomically create or replace several resources of this kind, in input order.
    /// No resource is changed unless every write validates and commits. Watchers
    /// receive a resync after success. Backends without batch support reject it.
    /// # Errors
    /// Returns revision conflicts, missing resources, invalid/unsupported batches,
    /// serialization failures, or backend errors without a partial commit.
    async fn commit_specs(
        &self,
        _writes: Vec<SpecWrite<S>>,
    ) -> Result<Vec<Resource<S>>, StoreError> {
        Err(StoreError::Invalid(
            "This store does not support atomic spec batches".into(),
        ))
    }

    /// Commit primary and companion kinds in one storage transaction.
    /// Implementations without cross-kind transactions reject companion batches
    /// before any writes; they never fall back to sequential commits.
    async fn commit_related(
        &self,
        writes: Vec<SpecWrite<S>>,
        related: Vec<RelatedBatch>,
    ) -> Result<CommitResult<S>, StoreError> {
        if !related.is_empty() {
            return Err(StoreError::Invalid(
                "This store does not support cross-kind transactions".into(),
            ));
        }
        Ok(CommitResult {
            primary: self.commit_specs(writes).await?,
            related: Vec::new(),
        })
    }

    /// Subscribe before listing to close the snapshot/subscription race.
    /// # Errors
    /// Returns backend failures during subscription.
    async fn watch(&self) -> Result<Watch, StoreError>;
    /// Append an event. Events do not increment resource revisions or wake controllers.
    /// # Errors
    /// Returns invalid event data, duplicate IDs, serialization, or backend failures.
    async fn emit(&self, event: Event) -> Result<(), StoreError>;
    /// Read events in insertion order, optionally for one subject of this kind.
    /// # Errors
    /// Returns backend or decoding failures.
    async fn events(&self, uid: Option<ResourceId>) -> Result<Vec<Event>, StoreError>;
    /// Read durable schedules for a controller. Timers are advisory; state wins.
    /// # Errors
    /// Returns backend or decoding failures.
    async fn schedules(&self, controller: &str) -> Result<Vec<Schedule>, StoreError>;
    /// Replace one controller's schedule. Missing resources discard the schedule.
    /// # Errors
    /// Returns invalid schedule data, serialization, or backend failures.
    async fn save_schedule(&self, controller: &str, schedule: Schedule) -> Result<(), StoreError>;
    /// Remove one controller's schedule; absence is a no-op.
    /// # Errors
    /// Returns backend failures.
    async fn clear_schedule(&self, controller: &str, uid: ResourceId) -> Result<(), StoreError>;
}

pub(crate) fn validate_kind<S: ResourceSpec>() -> Result<(), StoreError> {
    if S::KIND.trim().is_empty() {
        return Err(StoreError::Invalid(
            "resource kind must not be empty".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_event<S: ResourceSpec>(event: &Event) -> Result<(), StoreError> {
    if event.resource.kind != S::KIND
        || event.source.trim().is_empty()
        || event.reason.trim().is_empty()
    {
        return Err(StoreError::Invalid(
            "event kind must match the store; source and reason must not be empty".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_schedule(controller: &str, schedule: &Schedule) -> Result<(), StoreError> {
    if controller.trim().is_empty() || schedule.revision == 0 {
        return Err(StoreError::Invalid(
            "schedule requires a controller name and a nonzero revision".into(),
        ));
    }
    Ok(())
}
