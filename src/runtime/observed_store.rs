//! @locus component: setpoint.runtime

//! Observe a pass's status revisions without changing storage or watch semantics.

use crate::{
    Event, Mutation, Resource, ResourceId, ResourceSpec, Schedule, Store, StoreError, Watch,
};
use async_trait::async_trait;
use std::{collections::HashSet, sync::Arc};
use tokio::sync::Mutex;

#[derive(Default)]
pub(super) struct OwnWrites {
    pub status_revisions: HashSet<u64>,
    pub needs_requeue: bool,
}

/// Only status writes to the current primary are acknowledged by this pass.
/// Spec/lifecycle edits and writes to other resources must still cause work.
pub(super) struct ObservedStore<S: ResourceSpec> {
    pub inner: Arc<dyn Store<S>>,
    pub uid: ResourceId,
    pub writes: Arc<Mutex<OwnWrites>>,
}

#[async_trait]
impl<S: ResourceSpec> Store<S> for ObservedStore<S> {
    async fn get(&self, uid: ResourceId) -> Result<Option<Resource<S>>, StoreError> {
        self.inner.get(uid).await
    }
    async fn list(&self) -> Result<Vec<Resource<S>>, StoreError> {
        self.inner.list().await
    }
    async fn create(&self, spec: S, name: Option<String>) -> Result<Resource<S>, StoreError> {
        self.inner.create(spec, name).await
    }
    async fn mutate(
        &self,
        uid: ResourceId,
        expected_revision: u64,
        mutation: Mutation<S>,
    ) -> Result<Option<Resource<S>>, StoreError> {
        let status_write = matches!(
            mutation,
            Mutation::Status(_) | Mutation::StatusWithEvent { .. }
        );
        let result = self.inner.mutate(uid, expected_revision, mutation).await?;
        if uid == self.uid
            && let Some(resource) = &result
            && resource.metadata.revision != expected_revision
        {
            let mut writes = self.writes.lock().await;
            if status_write {
                writes.status_revisions.insert(resource.metadata.revision);
            } else {
                writes.needs_requeue = true;
            }
        }
        Ok(result)
    }
    async fn watch(&self) -> Result<Watch, StoreError> {
        self.inner.watch().await
    }
    async fn emit(&self, event: Event) -> Result<(), StoreError> {
        self.inner.emit(event).await
    }
    async fn events(&self, uid: Option<ResourceId>) -> Result<Vec<Event>, StoreError> {
        self.inner.events(uid).await
    }
    async fn schedules(&self, controller: &str) -> Result<Vec<Schedule>, StoreError> {
        self.inner.schedules(controller).await
    }
    async fn save_schedule(&self, controller: &str, schedule: Schedule) -> Result<(), StoreError> {
        self.inner.save_schedule(controller, schedule).await
    }
    async fn clear_schedule(&self, controller: &str, uid: ResourceId) -> Result<(), StoreError> {
        self.inner.clear_schedule(controller, uid).await
    }
}
