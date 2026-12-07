// @locus component: setpoint.wasm_labels
// @locus depends: setpoint.api
// @locus depends: setpoint.wasm

//! Durable media-label requests evaluated by digest-pinned WASM components.
//!
//! Tags are explicit snapshots (the CLI can capture them with native ffprobe).
//! The component cannot read media, mutate resources, or perform external effects.

use serde::{Deserialize, Serialize};
use setpoint::{Action, Mutation, Reconciler, Resource, ResourceSpec, Store, async_trait};
use setpoint_wasm::Host;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

/// Desired label policy and its immutable input snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelRequest {
    /// Absolute local component path; content is verified against `sha256` each call.
    pub component: PathBuf,
    /// Lowercase SHA-256 of the selected component's original bytes.
    pub sha256: String,
    /// Captured container tags. No missing metadata is invented by the host.
    pub tags: BTreeMap<String, String>,
}

impl ResourceSpec for LabelRequest {
    const KIND: &'static str = "wasm-media/Label.v1alpha1";
    type Status = LabelStatus;
}

/// Persisted outcome. Ready is current only when `observed_generation` matches.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum LabelStatus {
    /// The current desired policy has not been evaluated.
    #[default]
    Pending,
    /// Validated display label produced by the pinned policy.
    Ready {
        /// Human-readable label, at most 1,024 bytes and without control characters.
        label: String,
        /// Exact component bytes used for this observation.
        sha256: String,
    },
    /// Evaluation failed; the runtime retries with its normal error backoff.
    Blocked {
        /// Actionable host or guest diagnostic.
        message: String,
    },
}

/// Consumer failures retain their underlying host and store errors.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Component loading or execution failed.
    #[error(transparent)]
    Wasm(#[from] setpoint_wasm::Error),
    /// The component payload was not the expected JSON string.
    #[error("invalid label payload: {0}")]
    Json(#[from] serde_json::Error),
    /// The decoded label violates the consumer's display contract.
    #[error("label must be nonempty, at most 1024 bytes, and contain no control characters")]
    InvalidLabel,
    /// Relative component paths cannot retain identity across working directories.
    #[error("component path must be absolute")]
    RelativeComponent,
    /// Authoritative resource mutation or read failed.
    #[error(transparent)]
    Store(#[from] setpoint::StoreError),
}

/// Native controller that owns validation and optimistic status commits.
pub struct LabelController {
    host: Host,
}

impl LabelController {
    /// Bind a host; cloned hosts share their admission limit.
    pub fn new(host: Host) -> Self {
        Self { host }
    }

    async fn evaluate(&self, spec: &LabelRequest) -> Result<String, Error> {
        if !spec.component.is_absolute() {
            return Err(Error::RelativeComponent);
        }
        let output = self
            .host
            .run(
                &spec.component,
                &spec.sha256,
                serde_json::to_vec(&spec.tags)?,
            )
            .await?;
        let label: String = serde_json::from_slice(&output)?;
        if label.trim().is_empty() || label.len() > 1024 || label.chars().any(char::is_control) {
            return Err(Error::InvalidLabel);
        }
        Ok(label)
    }
}

#[async_trait]
impl Reconciler<LabelRequest> for LabelController {
    type Error = Error;

    async fn reconcile(
        &self,
        mut resource: Resource<LabelRequest>,
        store: Arc<dyn Store<LabelRequest>>,
    ) -> Result<Action, Error> {
        if resource.metadata.deletion_timestamp.is_some()
            || (resource.status.observed_generation == resource.metadata.generation
                && matches!(resource.status.data, LabelStatus::Ready { .. }))
        {
            return Ok(Action::AwaitChange);
        }
        let result = self.evaluate(&resource.spec).await;
        resource.status.data = match &result {
            Ok(label) => {
                resource.status.observed_generation = resource.metadata.generation;
                LabelStatus::Ready {
                    label: label.clone(),
                    sha256: resource.spec.sha256.clone(),
                }
            }
            Err(error) => LabelStatus::Blocked {
                message: error.to_string(),
            },
        };
        // Commit against the snapshot's revision. Changed intent, deletion, or
        // another writer rejects both stale success and stale failure observations.
        store
            .mutate(
                resource.metadata.uid,
                resource.metadata.revision,
                Mutation::Status(resource.status),
            )
            .await?;
        result?;
        Ok(Action::AwaitChange)
    }
}
