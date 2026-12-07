// @locus component: setpoint.store

//! Typed companion writes for transactions spanning resource kinds.
use super::{SpecWrite, StoreError, validate_kind};
use crate::{Resource, ResourceSpec};
#[cfg(any(feature = "sqlite", feature = "postgres"))]
use {super::batch, crate::ResourceId};

#[cfg(any(feature = "sqlite", feature = "postgres"))]
type ReadBody<'a> = dyn FnMut(ResourceId) -> Result<String, StoreError> + 'a;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
type Prepare = dyn FnOnce(&mut ReadBody<'_>) -> Result<Vec<PreparedResource>, StoreError> + Send;

/// A typed spec batch erased only at the storage transaction boundary.
/// Constructing this value never writes resources; normal mutation/revision rules
/// are evaluated against authoritative rows inside the eventual transaction.
pub struct RelatedBatch {
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    pub(super) kind: &'static str,
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    pub(super) count: usize,
    #[cfg(feature = "postgres")]
    pub(super) replacements: Vec<ResourceId>,
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    prepare: Box<Prepare>,
}
impl RelatedBatch {
    /// Include desired-state writes of one additional resource kind.
    /// # Errors
    /// Rejects invalid kinds or empty/oversized batches before storage admission.
    pub fn new<S: ResourceSpec>(writes: Vec<SpecWrite<S>>) -> Result<Self, StoreError> {
        validate_kind::<S>()?;
        if writes.is_empty() || writes.len() > 4096 {
            return Err(StoreError::Invalid(
                "Related batches require 1–4096 writes".into(),
            ));
        }
        #[cfg(not(any(feature = "sqlite", feature = "postgres")))]
        drop(writes);
        Ok(Self {
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            kind: S::KIND,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            count: writes.len(),
            #[cfg(feature = "postgres")]
            replacements: writes.iter().filter_map(SpecWrite::replacement).collect(),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            prepare: Box::new(move |read| {
                batch::prepare(writes, |uid| Ok(serde_json::from_str(&read(uid)?)?))?
                    .into_iter()
                    .map(|(change, resource)| {
                        Ok(PreparedResource {
                            change,
                            uid: resource.metadata.uid,
                            body: serde_json::to_string(&resource)?,
                        })
                    })
                    .collect()
            }),
        })
    }
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    pub(super) fn prepare(self, read: &mut ReadBody<'_>) -> Result<PreparedBatch, StoreError> {
        Ok(PreparedBatch {
            kind: self.kind,
            resources: (self.prepare)(read)?,
        })
    }
}
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(super) struct PreparedResource {
    pub change: batch::Change,
    pub uid: ResourceId,
    pub body: String,
}
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(super) struct PreparedBatch {
    pub kind: &'static str,
    pub resources: Vec<PreparedResource>,
}

/// Committed companion resources, decoded only as the kind originally supplied.
pub struct CommittedBatch {
    pub(super) kind: &'static str,
    pub(super) bodies: Vec<String>,
}
impl CommittedBatch {
    /// Resource kind of every row in this committed batch.
    pub fn kind(&self) -> &'static str {
        self.kind
    }
    /// Recover typed resources including generated runtime IDs and new revisions.
    /// # Errors
    /// Rejects a different requested kind or malformed serialized resources.
    pub fn decode<S: ResourceSpec>(&self) -> Result<Vec<Resource<S>>, StoreError> {
        if self.kind != S::KIND {
            return Err(StoreError::Invalid("Committed batch kind mismatch".into()));
        }
        self.bodies
            .iter()
            .map(|body| Ok(serde_json::from_str(body)?))
            .collect()
    }
}

/// Result of one atomic transaction; all kinds have committed before it returns.
pub struct CommitResult<S: ResourceSpec> {
    /// Resources belonging to the store on which the transaction was invoked.
    pub primary: Vec<Resource<S>>,
    /// Companion batches in request order.
    pub related: Vec<CommittedBatch>,
}

#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(super) fn validate<S: ResourceSpec>(
    primary_count: usize,
    related: &[RelatedBatch],
) -> Result<(), StoreError> {
    let mut kinds = std::collections::HashSet::from([S::KIND]);
    let mut count = primary_count;
    for batch in related {
        if !kinds.insert(batch.kind) {
            return Err(StoreError::Invalid(
                "A transaction must supply each resource kind once".into(),
            ));
        }
        count = count.saturating_add(batch.count);
    }
    if count > 4096 {
        return Err(StoreError::Invalid(
            "Transactions allow at most 4096 total writes".into(),
        ));
    }
    Ok(())
}
