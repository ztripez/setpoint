//! @locus component: setpoint.store

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use futures::StreamExt;
use tokio::sync::{Mutex, broadcast};

use super::{
    Mutation, Schedule, Store, StoreError, Watch, WatchEvent, mutation, validate_event,
    validate_kind, validate_schedule,
};
use crate::{Event, Resource, ResourceId, ResourceSpec};

struct State<S: ResourceSpec> {
    resources: BTreeMap<ResourceId, Resource<S>>,
    events: Vec<Event>,
    schedules: BTreeMap<(String, ResourceId), Schedule>,
}

/// Ephemeral store for one resource kind. Clones share state and watches.
#[derive(Clone)]
pub struct MemoryStore<S: ResourceSpec> {
    state: Arc<Mutex<State<S>>>,
    notifications: broadcast::Sender<WatchEvent>,
}

impl<S: ResourceSpec> MemoryStore<S> {
    /// Create a store with a bounded notification buffer of 256 entries.
    /// # Errors
    /// Returns an error if the resource kind is empty.
    pub fn new() -> Result<Self, StoreError> {
        Self::with_watch_capacity(256)
    }

    /// Create a store with an explicit watch buffer capacity. Lag produces `Resync`.
    /// # Errors
    /// Returns an error if the kind is empty or capacity is zero.
    pub fn with_watch_capacity(capacity: usize) -> Result<Self, StoreError> {
        validate_kind::<S>()?;
        if capacity == 0 {
            return Err(StoreError::Invalid(
                "watch capacity must be positive".into(),
            ));
        }
        let (notifications, _) = broadcast::channel(capacity);
        Ok(Self {
            state: Arc::new(Mutex::new(State {
                resources: BTreeMap::new(),
                events: Vec::new(),
                schedules: BTreeMap::new(),
            })),
            notifications,
        })
    }

    fn notify(&self, event: WatchEvent) {
        // No receivers is normal: startup scans recover all state later.
        if self.notifications.send(event).is_err() {
            tracing::trace!(kind = S::KIND, "mutation committed without active watchers");
        }
    }
}

#[async_trait]
impl<S: ResourceSpec> Store<S> for MemoryStore<S> {
    async fn get(&self, uid: ResourceId) -> Result<Option<Resource<S>>, StoreError> {
        Ok(self.state.lock().await.resources.get(&uid).cloned())
    }

    async fn list(&self) -> Result<Vec<Resource<S>>, StoreError> {
        Ok(self
            .state
            .lock()
            .await
            .resources
            .values()
            .cloned()
            .collect())
    }

    async fn create(&self, spec: S, name: Option<String>) -> Result<Resource<S>, StoreError> {
        let resource = Resource::new(spec, name);
        self.state
            .lock()
            .await
            .resources
            .insert(resource.metadata.uid, resource.clone());
        self.notify(WatchEvent::Added(resource.reference()));
        Ok(resource)
    }

    async fn mutate(
        &self,
        uid: ResourceId,
        expected_revision: u64,
        change: Mutation<S>,
    ) -> Result<Option<Resource<S>>, StoreError> {
        let mut state = self.state.lock().await;
        let before = state.resources.get(&uid).ok_or(StoreError::NotFound(uid))?;
        let reference = before.reference();
        let revision = before.metadata.revision;
        let (after, event) = mutation::apply(before.clone(), expected_revision, change)?;
        if let Some(event) = event {
            if state
                .events
                .iter()
                .any(|existing| existing.uid == event.uid)
            {
                return Err(StoreError::Invalid(format!(
                    "duplicate event {}",
                    event.uid
                )));
            }
            state.events.push(event);
        }
        match &after {
            Some(resource) if resource.metadata.revision != revision => {
                state.resources.insert(uid, resource.clone());
                self.notify(WatchEvent::Modified(reference));
            }
            None => {
                state.resources.remove(&uid);
                state.schedules.retain(|(_, key), _| *key != uid);
                self.notify(WatchEvent::Deleted(reference));
            }
            Some(_) => {}
        }
        Ok(after)
    }

    async fn commit_specs(
        &self,
        writes: Vec<super::SpecWrite<S>>,
    ) -> Result<Vec<Resource<S>>, StoreError> {
        let mut state = self.state.lock().await;
        let prepared = super::batch::prepare(writes, |uid| {
            state
                .resources
                .get(&uid)
                .cloned()
                .ok_or(StoreError::NotFound(uid))
        })?;
        let resources: Vec<_> = prepared.into_iter().map(|(_, resource)| resource).collect();
        for resource in &resources {
            state
                .resources
                .insert(resource.metadata.uid, resource.clone());
        }
        self.notify(WatchEvent::Resync);
        Ok(resources)
    }

    async fn watch(&self) -> Result<Watch, StoreError> {
        let mut receiver = self.notifications.subscribe();
        Ok(async_stream::stream! {
            yield Ok(WatchEvent::Resync);
            loop {
                match receiver.recv().await {
                    Ok(event) => yield Ok(event),
                    Err(broadcast::error::RecvError::Lagged(_)) => yield Ok(WatchEvent::Resync),
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
        .boxed())
    }

    async fn emit(&self, event: Event) -> Result<(), StoreError> {
        validate_event::<S>(&event)?;
        let mut state = self.state.lock().await;
        if state.events.iter().any(|e| e.uid == event.uid) {
            return Err(StoreError::Invalid(format!(
                "duplicate event {}",
                event.uid
            )));
        }
        state.events.push(event);
        Ok(())
    }

    async fn events(&self, uid: Option<ResourceId>) -> Result<Vec<Event>, StoreError> {
        Ok(self
            .state
            .lock()
            .await
            .events
            .iter()
            .filter(|event| uid.is_none_or(|id| event.resource.uid == id))
            .cloned()
            .collect())
    }

    async fn schedules(&self, controller: &str) -> Result<Vec<Schedule>, StoreError> {
        Ok(self
            .state
            .lock()
            .await
            .schedules
            .iter()
            .filter(|((name, _), _)| name == controller)
            .map(|(_, value)| value.clone())
            .collect())
    }

    async fn save_schedule(&self, controller: &str, schedule: Schedule) -> Result<(), StoreError> {
        validate_schedule(controller, &schedule)?;
        let mut state = self.state.lock().await;
        if state.resources.contains_key(&schedule.uid) {
            state
                .schedules
                .insert((controller.to_owned(), schedule.uid), schedule);
        }
        Ok(())
    }

    async fn clear_schedule(&self, controller: &str, uid: ResourceId) -> Result<(), StoreError> {
        self.state
            .lock()
            .await
            .schedules
            .remove(&(controller.to_owned(), uid));
        Ok(())
    }
}
