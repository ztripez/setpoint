// @locus component: setpoint.content

//! Artifact reconciliation through explicitly registered location readers.

use std::{collections::HashMap, sync::Arc};

use setpoint::{
    Action, ConditionStatus, Reconciler, Resource, ResourceId, Store, StoreError, async_trait,
};

use crate::{
    contracts::{Artifact, ArtifactStatus},
    status::save,
};

/// An adapter's interpretation of one location kind's authoritative resource state.
///
/// Readers observe resources; they do not call another controller or perform work
/// on its behalf. The reference application registers the implementations it uses.
#[async_trait]
pub trait LocationReader: Send + Sync {
    /// Resource kind interpreted by this reader.
    fn kind(&self) -> &'static str;

    /// Derive artifact availability from a location's current observations.
    /// # Errors
    /// Returns authoritative-store errors. Missing or unavailable locations are
    /// represented as blocked/pending artifact status, not successful availability.
    async fn observe(&self, uid: ResourceId) -> Result<ArtifactStatus, StoreError>;
}

/// One writer of artifact status, dispatching to application-selected adapters.
pub struct ArtifactController {
    readers: HashMap<&'static str, Arc<dyn LocationReader>>,
    event_source: &'static str,
}

impl ArtifactController {
    /// Register location readers, rejecting ambiguous ownership of a kind.
    /// # Errors
    /// Returns an invalid-configuration error for empty or duplicate kinds.
    pub fn new(
        readers: impl IntoIterator<Item = Arc<dyn LocationReader>>,
    ) -> Result<Self, StoreError> {
        let mut registered = HashMap::new();
        for reader in readers {
            let kind = reader.kind();
            if kind.trim().is_empty() || registered.insert(kind, reader).is_some() {
                return Err(StoreError::Invalid(format!(
                    "invalid or duplicate location reader: {kind}"
                )));
            }
        }
        Ok(Self {
            readers: registered,
            event_source: module_path!(),
        })
    }
    /// Set the stable event source used for Ready-condition history.
    /// Existing applications can retain their previous source across code relocation.
    #[must_use]
    pub fn with_event_source(mut self, source: &'static str) -> Self {
        self.event_source = source;
        self
    }
}

#[async_trait]
impl Reconciler<Artifact> for ArtifactController {
    type Error = StoreError;

    async fn reconcile(
        &self,
        mut resource: Resource<Artifact>,
        store: Arc<dyn Store<Artifact>>,
    ) -> Result<Action, StoreError> {
        if resource.metadata.deletion_timestamp.is_some() {
            return Ok(Action::AwaitChange);
        }
        let status = match self.readers.get(resource.spec.location.kind.as_str()) {
            Some(reader) => reader.observe(resource.spec.location.uid).await?,
            None => ArtifactStatus::Blocked {
                message: format!("unsupported location kind: {}", resource.spec.location.kind),
            },
        };
        let (ready, reason, message) = match &status {
            ArtifactStatus::Ready { .. } => (ConditionStatus::True, "Available", None),
            ArtifactStatus::Pending => (ConditionStatus::False, "AwaitingLocation", None),
            ArtifactStatus::Blocked { message } => (
                ConditionStatus::False,
                "LocationUnavailable",
                Some(message.clone()),
            ),
        };
        save(
            &mut resource,
            store.as_ref(),
            self.event_source,
            status,
            ready,
            reason,
            message,
        )
        .await?;
        Ok(Action::AwaitChange)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;
    use setpoint::{ResourceRef, SqliteStore};

    #[tokio::test]
    async fn missing_location_keeps_legacy_history_source_without_duplicate_events()
    -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("state.sqlite");
        let store = Arc::new(SqliteStore::<Artifact>::open(&path).await?);
        let artifact = store
            .create(
                Artifact {
                    location: ResourceRef {
                        kind: "example/AbsentLocation".into(),
                        uid: ResourceId::new_v4(),
                    },
                },
                None,
            )
            .await?;
        let uid = artifact.metadata.uid;
        let controller =
            ArtifactController::new([])?.with_event_source("arr::controllers::artifact");
        controller.reconcile(artifact, store.clone()).await?;
        drop(store);
        let store = Arc::new(SqliteStore::<Artifact>::open(&path).await?);
        let blocked = store.get(uid).await?.context("retained artifact")?;
        assert!(matches!(
            blocked.status.data,
            ArtifactStatus::Blocked { .. }
        ));
        let revision = blocked.metadata.revision;
        controller.reconcile(blocked, store.clone()).await?;
        assert_eq!(
            store.get(uid).await?.context("artifact")?.metadata.revision,
            revision
        );
        let events = store.events(Some(uid)).await?;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].source, "arr::controllers::artifact");
        Ok(())
    }
}
