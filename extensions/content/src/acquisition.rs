// @locus component: setpoint.content

//! Shared acquisition status and lifecycle, with application-selected source adapters.

use crate::{
    contracts::{Acquisition, AcquisitionStatus},
    status::save,
};
use setpoint::{
    Action, ConditionStatus, Mutation, Reconciler, Resource, Store, StoreError, async_trait,
};
use std::{collections::BTreeMap, sync::Arc};

/// Whether a provider has released the obligations held by an acquisition request.
#[derive(Clone, Debug)]
pub enum Release {
    /// No request-owned cleanup remains; independent published content may still exist.
    Complete,
    /// Cleanup is unfinished; use Setpoint scheduling and the provider's watches to resume it.
    Pending(Action),
}

/// Implementation-owned acquisition work; never writes the shared request's status.
///
/// The shared controller records this adapter's finalizer before invoking acquisition.
/// Implementations must recover work through durable request backlinks and preserve
/// published content. Calls may repeat after interruption or a revision conflict.
#[async_trait]
pub trait AcquisitionAdapter: Send + Sync {
    /// Authored source kind interpreted by this adapter.
    fn source_kind(&self) -> &'static str;
    /// Stable, unique cleanup obligation stored on requests before external work.
    /// Changing this value requires handling requests that already carry the old obligation.
    fn finalizer(&self) -> &'static str;
    /// Converge implementation-owned work and derive the request's current outcome.
    /// # Errors
    /// Returns storage or operational failures for Setpoint's retry policy.
    /// Expected pending/unavailable outcomes belong in the returned status.
    async fn acquire(
        &self,
        request: &Resource<Acquisition>,
    ) -> Result<(AcquisitionStatus, Action), StoreError>;
    /// Release this request's obligations when it is deleted or selects another adapter.
    ///
    /// The source reference may now name another provider. Cleanup must use durable
    /// ownership evidence and must not require the original source to still exist.
    /// # Errors
    /// Returns unfinished cleanup failures; the finalizer remains recorded for retry.
    async fn release(&self, request: &Resource<Acquisition>) -> Result<Release, StoreError>;
}

/// Sole writer of shared acquisition status; providers own their work resources.
pub struct AcquisitionController {
    adapters: BTreeMap<&'static str, Arc<dyn AcquisitionAdapter>>,
    event_source: &'static str,
}
impl AcquisitionController {
    /// Bind adapters, rejecting ambiguous source routing or cleanup ownership.
    /// # Errors
    /// Rejects empty or duplicate source kinds and finalizer identifiers.
    pub fn new(
        adapters: impl IntoIterator<Item = Arc<dyn AcquisitionAdapter>>,
    ) -> Result<Self, StoreError> {
        let mut registered = BTreeMap::new();
        let mut finalizers = std::collections::BTreeSet::new();
        for adapter in adapters {
            let kind = adapter.source_kind();
            if kind.trim().is_empty()
                || adapter.finalizer().trim().is_empty()
                || !finalizers.insert(adapter.finalizer())
                || registered.insert(kind, adapter).is_some()
            {
                return Err(StoreError::Invalid(format!(
                    "empty or duplicate acquisition source kind or finalizer: {kind}"
                )));
            }
        }
        Ok(Self {
            adapters: registered,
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

    async fn outcome(
        &self,
        resource: &Resource<Acquisition>,
        store: &dyn Store<Acquisition>,
    ) -> Result<(Option<AcquisitionStatus>, Action), StoreError> {
        let deleting = resource.metadata.deletion_timestamp.is_some();
        let active = self.adapters.get(resource.spec.source.kind.as_str());
        // Finalizers, rather than the current source, identify earlier providers
        // whose work must be released before this request can change ownership.
        for finalizer in &resource.metadata.finalizers {
            let Some(owner) = self
                .adapters
                .values()
                .find(|item| item.finalizer() == finalizer)
            else {
                return Ok((
                    Some(AcquisitionStatus::Blocked {
                        message: format!(
                            "acquisition cleanup requires unavailable provider for finalizer: {finalizer}"
                        ),
                    }),
                    Action::AwaitChange,
                ));
            };
            if !deleting && active.is_some_and(|item| item.finalizer() == owner.finalizer()) {
                continue;
            }
            match owner.release(resource).await? {
                Release::Pending(action) => return Ok((Some(AcquisitionStatus::Pending), action)),
                Release::Complete => {
                    let remaining = store
                        .mutate(
                            resource.metadata.uid,
                            resource.metadata.revision,
                            Mutation::RemoveFinalizer(finalizer.clone()),
                        )
                        .await?;
                    return Ok((
                        None,
                        if remaining.is_some() {
                            Action::RequeueNow
                        } else {
                            Action::AwaitChange
                        },
                    ));
                }
            }
        }
        if deleting {
            return Ok((None, Action::AwaitChange));
        }
        let Some(adapter) = active else {
            return Ok((
                Some(AcquisitionStatus::Unavailable {
                    message: format!(
                        "unsupported acquisition source kind: {}",
                        resource.spec.source.kind
                    ),
                }),
                Action::AwaitChange,
            ));
        };
        if !resource.metadata.finalizers.contains(adapter.finalizer()) {
            store
                .mutate(
                    resource.metadata.uid,
                    resource.metadata.revision,
                    Mutation::AddFinalizer(adapter.finalizer().into()),
                )
                .await?;
            return Ok((None, Action::RequeueNow));
        }
        let (status, action) = adapter.acquire(resource).await?;
        Ok((Some(status), action))
    }
}

#[async_trait]
impl Reconciler<Acquisition> for AcquisitionController {
    type Error = StoreError;
    async fn reconcile(
        &self,
        mut resource: Resource<Acquisition>,
        store: Arc<dyn Store<Acquisition>>,
    ) -> Result<Action, StoreError> {
        let (status, action) = self.outcome(&resource, store.as_ref()).await?;
        if let Some(status) = status {
            let (ready, reason, message) = match &status {
                AcquisitionStatus::Ready { .. } => (ConditionStatus::True, "Published", None),
                AcquisitionStatus::Pending => (ConditionStatus::False, "Acquiring", None),
                AcquisitionStatus::Blocked { message } => (
                    ConditionStatus::False,
                    "AcquisitionBlocked",
                    Some(message.clone()),
                ),
                AcquisitionStatus::Unavailable { message } => (
                    ConditionStatus::False,
                    "SourceUnavailable",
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
        }
        Ok(action)
    }
}

#[cfg(test)]
mod tests;
