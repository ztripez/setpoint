//! @locus component: setpoint.model

//! Domain-independent resource, condition, and event types.

use std::{collections::BTreeSet, fmt::Debug};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

/// Globally unique identity, independent of an optional display name.
pub type ResourceId = Uuid;

/// Application-defined desired state and its associated observed-state payload.
///
/// `KIND` is a stable storage discriminator. One kind must always use the same
/// schema within a database. Applications own schema migrations between versions.
pub trait ResourceSpec:
    Clone + Debug + PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static
{
    /// Stable, nonempty kind name; it is not a Rust type name.
    const KIND: &'static str;
    /// Application-defined observations, embedded in [`Status`].
    type Status: Clone
        + Debug
        + Default
        + PartialEq
        + Serialize
        + DeserializeOwned
        + Send
        + Sync
        + 'static;
}

/// Store-owned lifecycle and concurrency metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Metadata {
    /// Immutable identity assigned at creation.
    pub uid: ResourceId,
    /// Optional display name; names are not unique keys.
    pub name: Option<String>,
    /// Starts at one and advances only when desired state changes.
    pub generation: u64,
    /// Starts at one and advances on each actual stored mutation.
    pub revision: u64,
    /// Creation time in UTC.
    pub created_at: DateTime<Utc>,
    /// Time of the most recent actual mutation.
    pub updated_at: DateTime<Utc>,
    /// Irreversible deletion intent; cleanup must finish before removal.
    pub deletion_timestamp: Option<DateTime<Utc>>,
    /// Explicit cleanup obligations. New obligations cannot be added during deletion.
    pub finalizers: BTreeSet<String>,
}

/// An authoritative resource snapshot. Mutating a snapshot does not change storage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(bound = "S: ResourceSpec")]
pub struct Resource<S: ResourceSpec> {
    /// Store-owned identity and lifecycle.
    pub metadata: Metadata,
    /// Desired state.
    pub spec: S,
    /// Observed generation, conditions, and application data.
    pub status: Status<S::Status>,
}

impl<S: ResourceSpec> Resource<S> {
    pub(crate) fn new(spec: S, name: Option<String>) -> Self {
        let now = Utc::now();
        Self {
            metadata: Metadata {
                uid: Uuid::new_v4(),
                name,
                generation: 1,
                revision: 1,
                created_at: now,
                updated_at: now,
                deletion_timestamp: None,
                finalizers: BTreeSet::new(),
            },
            spec,
            status: Status::default(),
        }
    }

    /// Erase the payload type while retaining kind and identity.
    pub fn reference(&self) -> ResourceRef {
        ResourceRef {
            kind: S::KIND.to_owned(),
            uid: self.metadata.uid,
        }
    }
}

/// A lightweight reference, without implied ownership or cascading deletion.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ResourceRef {
    /// Stable application-defined resource kind.
    pub kind: String,
    /// Identity within that kind.
    pub uid: ResourceId,
}

/// Common observations plus a typed application payload.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status<T = ()> {
    /// Last generation successfully observed; zero means not yet observed.
    pub observed_generation: u64,
    /// Current conditions, unique by `type_`.
    pub conditions: Vec<Condition>,
    /// Application observations, including durable progress for external operations.
    pub data: T,
}

impl<T> Status<T> {
    /// Insert or replace a condition, preserving transition time unless its state changes.
    ///
    /// Reason, message, or observed-generation changes alone are not transitions.
    pub fn set_condition(&mut self, mut condition: Condition) {
        if let Some(existing) = self
            .conditions
            .iter_mut()
            .find(|c| c.type_ == condition.type_)
        {
            if existing.status == condition.status {
                condition.last_transition_time = existing.last_transition_time;
            }
            *existing = condition;
        } else {
            self.conditions.push(condition);
        }
    }
}

/// Three-valued state of an application-defined condition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConditionStatus {
    /// The condition is satisfied.
    True,
    /// The condition is not satisfied.
    False,
    /// There is insufficient evidence to decide.
    Unknown,
}

/// A current observation; it is not an activity history entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Condition {
    /// Application-defined name, for example `Ready`.
    #[serde(rename = "type")]
    pub type_: String,
    /// Current state of this condition.
    pub status: ConditionStatus,
    /// Machine-readable explanation.
    pub reason: Option<String>,
    /// Human-readable explanation.
    pub message: Option<String>,
    /// Generation to which this observation applies.
    pub observed_generation: Option<u64>,
    /// Time when the condition's state last changed.
    pub last_transition_time: DateTime<Utc>,
}

/// Severity of a historical event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum EventLevel {
    /// Expected application activity.
    Normal,
    /// Activity requiring attention.
    Warning,
}

/// Historical activity, never authoritative resource state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    /// Event identity; duplicate IDs are rejected by storage.
    pub uid: Uuid,
    /// Subject, which may already have been physically deleted.
    pub resource: ResourceRef,
    /// Event severity.
    pub level: EventLevel,
    /// Application-defined machine-readable reason.
    pub reason: String,
    /// Human-readable detail.
    pub message: String,
    /// Controller or application component that emitted the event.
    pub source: String,
    /// Occurrence time in UTC.
    pub timestamp: DateTime<Utc>,
    /// Optional application-defined structured detail.
    pub data: Option<serde_json::Value>,
}

impl Event {
    /// Construct a normal event with a fresh identity and the current timestamp.
    pub fn new(
        resource: ResourceRef,
        source: impl Into<String>,
        reason: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            uid: Uuid::new_v4(),
            resource,
            level: EventLevel::Normal,
            reason: reason.into(),
            message: message.into(),
            source: source.into(),
            timestamp: Utc::now(),
            data: None,
        }
    }
}
