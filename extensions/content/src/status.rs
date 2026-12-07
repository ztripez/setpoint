// @locus component: setpoint.content

//! Shared status-envelope writes, preserving Setpoint's revision checks.

use chrono::Utc;
use setpoint::{
    Condition, ConditionStatus, Event, EventLevel, Mutation, Resource, ResourceSpec, Store,
};

use setpoint::StoreError;

/// Persist observations and Ready diagnostics, atomically recording condition changes.
/// The caller owns the source, reason, and message. History does not drive reconciliation.
/// # Errors
/// Returns revision conflicts, storage failures, or invalid status/event mutations.
pub async fn save<S: ResourceSpec>(
    resource: &mut Resource<S>,
    store: &dyn Store<S>,
    source: &str,
    data: S::Status,
    ready: ConditionStatus,
    reason: &str,
    message: Option<String>,
) -> Result<(), StoreError> {
    save_with_event(
        resource,
        store,
        source,
        data,
        (ready, reason, message),
        None,
    )
    .await
}

/// Persist an application-owned event atomically with its status checkpoint.
/// Without an event, retain the ordinary Ready-condition diagnostic behavior.
/// # Errors
/// Returns revision conflicts, storage failures, or invalid status/event mutations.
pub async fn save_with_event<S: ResourceSpec>(
    resource: &mut Resource<S>,
    store: &dyn Store<S>,
    source: &str,
    data: S::Status,
    ready_update: (ConditionStatus, &str, Option<String>),
    event: Option<Event>,
) -> Result<(), StoreError> {
    let (ready, reason, message) = ready_update;
    let previous = resource
        .status
        .conditions
        .iter()
        .find(|condition| condition.type_ == "Ready")
        .cloned();
    resource.status.data = data;
    resource.status.observed_generation = resource.metadata.generation;
    resource.status.set_condition(Condition {
        type_: "Ready".into(),
        status: ready,
        reason: Some(reason.into()),
        message,
        observed_generation: Some(resource.metadata.generation),
        last_transition_time: Utc::now(),
    });
    let condition = resource
        .status
        .conditions
        .iter()
        .find(|condition| condition.type_ == "Ready")
        .ok_or_else(|| StoreError::Invalid("Ready condition was not recorded".into()))?;
    // Repeated failures and transfer-byte checkpoints are not new transitions.
    // A new generation still records its observation even if the result is equal.
    let changed = previous.as_ref().is_none_or(|old| {
        old.status != condition.status
            || old.reason != condition.reason
            || old.message != condition.message
            || old.observed_generation != condition.observed_generation
    });
    let mutation = if let Some(event) = event {
        Mutation::StatusWithEvent {
            status: resource.status.clone(),
            event,
        }
    } else if changed {
        let mut event = Event::new(
            resource.reference(),
            source,
            reason,
            condition
                .message
                .clone()
                .unwrap_or_else(|| format!("Ready: {ready:?} ({reason})")),
        );
        if ready == ConditionStatus::False && condition.message.is_some() {
            event.level = EventLevel::Warning;
        }
        event.data = Some(serde_json::json!({
            "name": resource.metadata.name,
            "generation": resource.metadata.generation,
            "resource_revision": resource.metadata.revision.checked_add(1).ok_or(StoreError::CounterOverflow)?,
            "condition": condition,
        }));
        Mutation::StatusWithEvent {
            status: resource.status.clone(),
            event,
        }
    } else {
        Mutation::Status(resource.status.clone())
    };
    *resource = store
        .mutate(resource.metadata.uid, resource.metadata.revision, mutation)
        .await?
        .ok_or_else(|| {
            StoreError::Invalid("status mutation unexpectedly deleted a resource".into())
        })?;
    Ok(())
}

#[cfg(test)]
mod tests;
