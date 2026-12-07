// @locus component: setpoint.inputs
// @locus depends: setpoint.api

//! Read-only dependency observations over application-owned Setpoint stores.
//! Checks detect changed revisions and membership; they are not transactions or locks.
mod inputs;
pub use inputs::Inputs;
use serde::{Deserialize, Serialize};
use setpoint::{Resource, ResourceRef, ResourceSpec, StoreError, async_trait};

/// Revision of an authoritative input, including a missing resource observation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct InputVersion {
    /// Referenced input resource.
    pub resource: ResourceRef,
    /// Exact observed revision, or absent when missing/disabled.
    pub revision: Option<u64>,
}

/// Read access to existing authoritative stores, without opening or registering another store.
/// Implementations preserve their host error type and may override typed reads to avoid JSON conversion.
#[async_trait]
pub trait ResourceReader: Send + Sync + 'static {
    /// Read-only host configuration exposed to evaluators, without store mutation capabilities.
    type Context: ?Sized + Sync;
    /// Borrow host configuration. Implementations must not expose write-capable stores here.
    fn context(&self) -> &Self::Context;
    /// Host failure type; operational failures must not become missing-resource observations.
    type Error: std::error::Error
        + Send
        + Sync
        + From<StoreError>
        + From<serde_json::Error>
        + 'static;
    /// Construct a visible invalid-input error in the host's error vocabulary.
    fn invalid(message: String) -> Self::Error;
    /// Whether the host currently registers this kind.
    fn contains(&self, kind: &str) -> bool;
    /// Read an envelope, returning `None` only for confirmed absence.
    /// # Errors
    /// Returns unregistered-kind, storage and serialization errors.
    async fn get_raw(
        &self,
        reference: &ResourceRef,
    ) -> Result<Option<serde_json::Value>, Self::Error>;
    /// List current envelopes for a registered kind.
    /// # Errors
    /// Returns unregistered-kind, storage and serialization errors.
    async fn list_raw(&self, kind: &str) -> Result<serde_json::Value, Self::Error>;
    /// Read a canonical typed resource from the same authoritative store.
    /// # Errors
    /// Returns read or decoding errors.
    async fn read<S: ResourceSpec>(
        &self,
        reference: &ResourceRef,
    ) -> Result<Option<Resource<S>>, Self::Error> {
        self.get_raw(reference)
            .await?
            .map(|value| serde_json::from_value(value).map_err(Into::into))
            .transpose()
    }
    /// Read a canonical typed collection from the same authoritative store.
    /// # Errors
    /// Returns read or decoding errors.
    async fn list<S: ResourceSpec>(&self) -> Result<Vec<Resource<S>>, Self::Error> {
        Ok(serde_json::from_value(self.list_raw(S::KIND).await?)?)
    }
}
