//! @locus component: setpoint.store

use std::collections::BTreeSet;

use chrono::Utc;

use super::{Mutation, StoreError, validate_event};
use crate::{Event, Resource, ResourceSpec};

pub(super) fn apply<S: ResourceSpec>(
    mut resource: Resource<S>,
    expected: u64,
    mutation: Mutation<S>,
) -> Result<(Option<Resource<S>>, Option<Event>), StoreError> {
    let meta = &mut resource.metadata;
    if expected != meta.revision {
        return Err(StoreError::Conflict {
            uid: meta.uid,
            expected,
            actual: meta.revision,
        });
    }
    let event = if let Mutation::StatusWithEvent { event, .. } = &mutation {
        validate_event::<S>(event)?;
        if event.resource.uid != meta.uid {
            return Err(StoreError::Invalid(
                "status event must refer to the mutated resource".into(),
            ));
        }
        Some(event.clone())
    } else {
        None
    };
    let changed = match mutation {
        Mutation::Spec(spec) => {
            if meta.deletion_timestamp.is_some() {
                return Err(StoreError::Deleting(meta.uid));
            }
            if resource.spec == spec {
                false
            } else {
                meta.generation = meta
                    .generation
                    .checked_add(1)
                    .ok_or(StoreError::CounterOverflow)?;
                resource.spec = spec;
                true
            }
        }
        Mutation::Status(status) | Mutation::StatusWithEvent { status, .. } => {
            let mut types = BTreeSet::new();
            if status.observed_generation > meta.generation
                || status.conditions.iter().any(|c| {
                    c.type_.trim().is_empty()
                        || !types.insert(&c.type_)
                        || c.observed_generation.is_some_and(|g| g > meta.generation)
                })
            {
                return Err(StoreError::Invalid(
                    "status refers to a future generation or has empty/duplicate conditions".into(),
                ));
            }
            if resource.status == status {
                false
            } else {
                resource.status = status;
                true
            }
        }
        Mutation::AddFinalizer(name) => {
            if meta.deletion_timestamp.is_some() {
                return Err(StoreError::Deleting(meta.uid));
            }
            if name.trim().is_empty() {
                return Err(StoreError::Invalid("finalizer must not be empty".into()));
            }
            meta.finalizers.insert(name)
        }
        Mutation::RemoveFinalizer(name) => meta.finalizers.remove(&name),
        Mutation::Delete => {
            if meta.deletion_timestamp.is_some() {
                false
            } else {
                meta.deletion_timestamp = Some(Utc::now());
                true
            }
        }
    };
    if meta.deletion_timestamp.is_some() && meta.finalizers.is_empty() {
        return Ok((None, event));
    }
    if changed {
        meta.revision = meta
            .revision
            .checked_add(1)
            .ok_or(StoreError::CounterOverflow)?;
        meta.updated_at = Utc::now();
    }
    Ok((Some(resource), event))
}
