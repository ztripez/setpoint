//! @locus component: setpoint.store

//! Shared validation and preparation for atomic desired-state batches.
use super::{Mutation, StoreError, mutation};
use crate::{Resource, ResourceId, ResourceSpec};
use std::collections::HashSet;

/// One desired-state write in an all-or-nothing batch for a single resource kind.
#[derive(Clone, Debug)]
pub enum SpecWrite<S: ResourceSpec> {
    /// Create a resource with a fresh runtime identity.
    Create {
        /// Initial desired state.
        spec: S,
        /// Optional display name.
        name: Option<String>,
    },
    /// Replace an existing resource's desired state at exactly one revision.
    Replace {
        /// Existing runtime identity.
        uid: ResourceId,
        /// Required current revision.
        expected_revision: u64,
        /// New desired state.
        spec: S,
    },
}

#[cfg(feature = "postgres")]
impl<S: ResourceSpec> SpecWrite<S> {
    pub(super) fn replacement(&self) -> Option<ResourceId> {
        match self {
            Self::Create { .. } => None,
            Self::Replace { uid, .. } => Some(*uid),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Change {
    Create,
    Replace,
    Unchanged,
}

pub(super) fn prepare<S: ResourceSpec>(
    writes: Vec<SpecWrite<S>>,
    mut read: impl FnMut(ResourceId) -> Result<Resource<S>, StoreError>,
) -> Result<Vec<(Change, Resource<S>)>, StoreError> {
    if writes.is_empty() || writes.len() > 4096 {
        return Err(StoreError::Invalid(
            "Spec batches require 1–4096 writes".into(),
        ));
    }
    let mut replaced = HashSet::new();
    writes
        .into_iter()
        .map(|write| match write {
            SpecWrite::Create { spec, name } => Ok((Change::Create, Resource::new(spec, name))),
            SpecWrite::Replace {
                uid,
                expected_revision,
                spec,
            } => {
                if !replaced.insert(uid) {
                    return Err(StoreError::Invalid(format!(
                        "Duplicate batch replacement {uid}"
                    )));
                }
                let (resource, _) =
                    mutation::apply(read(uid)?, expected_revision, Mutation::Spec(spec))?;
                let resource = resource.ok_or_else(|| {
                    StoreError::Invalid("Spec replacement unexpectedly deleted a resource".into())
                })?;
                let change = if resource.metadata.revision == expected_revision {
                    Change::Unchanged
                } else {
                    Change::Replace
                };
                Ok((change, resource))
            }
        })
        .collect()
}
