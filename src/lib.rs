//! @locus component: setpoint.api
//! @locus depends: setpoint.model
//! @locus depends: setpoint.runtime
//! @locus depends: setpoint.store

#![doc = include_str!("../README.md")]

pub mod model;
pub mod runtime;
pub mod store;

pub use async_trait::async_trait;
pub use model::{
    Condition, ConditionStatus, Event, EventLevel, Metadata, Resource, ResourceId, ResourceRef,
    ResourceSpec, Status,
};
pub use runtime::{
    Action, Backoff, Controller, ControllerConfig, Reconciler, Runtime, RuntimeError,
};
#[cfg(feature = "sqlite")]
pub use store::SqliteStore;
pub use store::{MemoryStore, Mutation, Schedule, SpecWrite, Store, StoreError, Watch, WatchEvent};
pub use tokio_util::sync::CancellationToken;

#[cfg(all(feature = "sqlite", feature = "postgres"))]
pub use store::MigrationSummary;
pub use store::{CommitResult, CommittedBatch, RelatedBatch};
#[cfg(feature = "postgres")]
pub use store::{PostgresDatabase, PostgresOwnership, PostgresStore};
