//! @locus component: setpoint.runtime

use std::{
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use futures::{
    StreamExt,
    stream::{BoxStream, SelectAll},
};
use tokio::{sync::watch, task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::{
    Action, Reconciler, RuntimeError,
    observed_store::{ObservedStore, OwnWrites},
    queue::Queue,
};
use crate::{
    ResourceId, ResourceRef, ResourceSpec, Schedule, Store, StoreError, Watch, WatchEvent,
};

/// Local concurrency and recovery settings.
#[derive(Clone, Debug)]
pub struct ControllerConfig {
    /// Maximum simultaneous reconciliations of different resources. Must be positive.
    pub concurrency: usize,
    /// Periodic scan for changed revisions in case notification delivery stops.
    /// Unchanged resources are not requeued. Must be positive.
    pub resync_interval: Duration,
}

impl Default for ControllerConfig {
    fn default() -> Self {
        Self {
            concurrency: 4,
            resync_interval: Duration::from_secs(30),
        }
    }
}

enum Trigger {
    Primary(WatchEvent),
    Related(Vec<ResourceId>),
    ResyncRelated,
    Closed,
}

type Triggers = BoxStream<'static, Result<Trigger, StoreError>>;

/// A named controller for one kind, with optional watches on related resource kinds.
pub struct Controller<S: ResourceSpec, R: Reconciler<S>> {
    pub(super) name: String,
    store: Arc<dyn Store<S>>,
    reconciler: Arc<R>,
    config: ControllerConfig,
    concurrency: Option<watch::Receiver<NonZeroUsize>>,
    related: Vec<Triggers>,
}

impl<S: ResourceSpec, R: Reconciler<S>> Controller<S, R> {
    /// Construct a controller. Registration validates its configuration.
    pub fn new(name: impl Into<String>, store: Arc<dyn Store<S>>, reconciler: R) -> Self {
        Self {
            name: name.into(),
            store,
            reconciler: Arc::new(reconciler),
            config: ControllerConfig::default(),
            concurrency: None,
            related: Vec::new(),
        }
    }

    /// Set worker concurrency and recovery scan interval.
    #[must_use]
    pub fn with_config(mut self, config: ControllerConfig) -> Self {
        self.config = config;
        self
    }

    /// Follow a live worker limit instead of the static configuration's concurrency.
    /// Increasing it dispatches waiting resources immediately. Decreasing it lets active
    /// reconciliations finish before dispatching more. Closing the channel stops the
    /// controller with an error; the sender must live as long as the runtime.
    #[must_use]
    pub fn with_concurrency(mut self, limit: watch::Receiver<NonZeroUsize>) -> Self {
        self.concurrency = Some(limit);
        self
    }

    fn concurrency(&self) -> usize {
        self.concurrency
            .as_ref()
            .map_or(self.config.concurrency, |limit| limit.borrow().get())
    }

    /// Map related-resource notifications, including deletions, to primary identities.
    ///
    /// A related resync requeues all primaries because mappings of missed deletions
    /// cannot be reconstructed from the current related-resource list alone.
    /// A mapper must be fast and must not perform blocking I/O.
    #[must_use]
    pub fn watches(
        mut self,
        watch: Watch,
        mapper: impl Fn(ResourceRef) -> Vec<ResourceId> + Send + Sync + 'static,
    ) -> Self {
        self.related.push(
            watch
                .map(move |event| {
                    event.map(|event| match event {
                        WatchEvent::Resync => Trigger::ResyncRelated,
                        WatchEvent::Added(reference)
                        | WatchEvent::Modified(reference)
                        | WatchEvent::Deleted(reference) => Trigger::Related(mapper(reference)),
                    })
                })
                .boxed(),
        );
        self
    }

    /// Requeue all primary resources whenever a related watch reports a change.
    ///
    /// This uses a full primary-store scan and is suitable for small collections
    /// whose parent identity cannot be determined from the changed reference alone.
    /// Deletions and resyncs also wake all primaries. Use [`Self::watches`] when a
    /// reference-to-primary mapping is available and a full scan is unnecessary.
    #[must_use]
    pub fn watches_all(mut self, watch: Watch) -> Self {
        self.related.push(
            watch
                .map(|event| event.map(|_| Trigger::ResyncRelated))
                .boxed(),
        );
        self
    }

    pub(super) fn validate(&self) -> Result<(), RuntimeError> {
        if self.name.trim().is_empty()
            || self.config.concurrency == 0
            || self.config.resync_interval.is_zero()
        {
            return Err(RuntimeError::Invalid(
                "name, positive concurrency, and positive resync interval are required".into(),
            ));
        }
        if Instant::now()
            .checked_add(self.config.resync_interval)
            .is_none()
        {
            return Err(RuntimeError::Invalid(
                "resync interval exceeds timer range".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn run(mut self, shutdown: CancellationToken) -> Result<(), RuntimeError> {
        // Subscribe before the startup snapshot so a concurrent writer cannot fall
        // into a list/watch gap. Each source gets an explicit end-of-stream error.
        let primary = self
            .store
            .watch()
            .await?
            .map(|event| event.map(Trigger::Primary))
            .boxed();
        self.related.push(primary);
        let mut watches = SelectAll::new();
        for source in self.related.drain(..) {
            watches.push(
                source
                    .chain(futures::stream::once(async { Ok(Trigger::Closed) }))
                    .boxed(),
            );
        }
        let mut runner = Runner::new(self);
        runner.recover().await?;
        let result = runner.drive(&mut watches, &shutdown).await;
        if result.is_err() {
            // This token is shared by the runtime's controllers. Signal peers
            // before waiting for our own active reconciliations to finish.
            shutdown.cancel();
        }
        // Always join active work, including on watch/storage failure. Never detach
        // a task that can still be performing an external side effect.
        let drained = runner.drain().await;
        result.and(drained)
    }
}

struct Completion {
    uid: ResourceId,
    revision: u64,
    own_writes: OwnWrites,
    action: Action,
    failures: u32,
}

struct Runner<S: ResourceSpec, R: Reconciler<S>> {
    controller: Controller<S, R>,
    queue: Queue,
    active: HashSet<ResourceId>,
    seen: HashMap<ResourceId, u64>,
    pending_primary: HashMap<ResourceId, HashSet<u64>>,
    failures: HashMap<ResourceId, u32>,
    tasks: JoinSet<Result<Completion, RuntimeError>>,
    completed: u64,
}

impl<S: ResourceSpec, R: Reconciler<S>> Runner<S, R> {
    fn new(controller: Controller<S, R>) -> Self {
        Self {
            controller,
            queue: Queue::default(),
            active: HashSet::new(),
            seen: HashMap::new(),
            pending_primary: HashMap::new(),
            failures: HashMap::new(),
            tasks: JoinSet::new(),
            completed: 0,
        }
    }

    async fn recover(&mut self) -> Result<(), RuntimeError> {
        let schedules: HashMap<_, _> = self
            .controller
            .store
            .schedules(&self.controller.name)
            .await?
            .into_iter()
            .map(|s| (s.uid, s))
            .collect();
        for resource in self.controller.store.list().await? {
            let uid = resource.metadata.uid;
            let revision = resource.metadata.revision;
            self.seen.insert(uid, revision);
            let mut due = Instant::now();
            if let Some(schedule) = schedules.get(&uid) {
                self.failures.insert(uid, schedule.failures);
                if schedule.revision == revision {
                    let delay = (schedule.due_at - Utc::now())
                        .to_std()
                        .unwrap_or(Duration::ZERO);
                    due = deadline(delay)?;
                }
            }
            self.queue.schedule(uid, due);
        }
        Ok(())
    }

    async fn scan(&mut self, all: bool) -> Result<(), RuntimeError> {
        let mut current = HashMap::new();
        for resource in self.controller.store.list().await? {
            let uid = resource.metadata.uid;
            let revision = resource.metadata.revision;
            if all {
                self.queue.schedule(uid, Instant::now());
            } else if self.seen.get(&uid) != Some(&revision) {
                self.primary_changed(uid, revision);
            }
            current.insert(uid, revision);
        }
        for uid in self.seen.keys().filter(|uid| !current.contains_key(uid)) {
            self.queue.remove(*uid);
            self.failures.remove(uid);
        }
        self.seen = current;
        Ok(())
    }

    async fn trigger(&mut self, trigger: Trigger) -> Result<(), RuntimeError> {
        match trigger {
            Trigger::Closed => return Err(RuntimeError::WatchClosed(self.controller.name.clone())),
            Trigger::Primary(WatchEvent::Resync) => self.scan(false).await?,
            Trigger::ResyncRelated => self.scan(true).await?,
            Trigger::Related(ids) => {
                for uid in ids {
                    self.queue.schedule(uid, Instant::now());
                }
            }
            Trigger::Primary(WatchEvent::Deleted(reference)) => {
                self.queue.remove(reference.uid);
                self.seen.remove(&reference.uid);
                self.failures.remove(&reference.uid);
            }
            Trigger::Primary(WatchEvent::Added(reference) | WatchEvent::Modified(reference)) => {
                // Reading now suppresses obsolete buffered events and marks the latest
                // revision seen. Reconciliation will read again when it actually starts.
                if let Some(resource) = self.controller.store.get(reference.uid).await? {
                    let revision = resource.metadata.revision;
                    if self.seen.insert(reference.uid, revision) != Some(revision) {
                        self.primary_changed(reference.uid, revision);
                    }
                }
            }
        }
        Ok(())
    }

    fn primary_changed(&mut self, uid: ResourceId, revision: u64) {
        if self.active.contains(&uid) {
            // A watch can arrive before the mutating call returns. Classify it only
            // once the pass reports which status revisions it actually committed.
            self.pending_primary
                .entry(uid)
                .or_default()
                .insert(revision);
        } else {
            self.queue.schedule(uid, Instant::now());
        }
    }

    fn dispatch(&mut self) {
        while self.active.len() < self.controller.concurrency() {
            let Some(uid) = self.queue.pop_ready(&self.active) else {
                break;
            };
            self.active.insert(uid);
            let store = Arc::clone(&self.controller.store);
            let reconciler = Arc::clone(&self.controller.reconciler);
            let failures = self.failures.get(&uid).copied().unwrap_or(0);
            let span = tracing::info_span!("reconcile", controller = %self.controller.name, kind = S::KIND, resource = %uid);
            self.tasks.spawn(
                async move {
                    let start = Instant::now();
                    let Some(resource) = store.get(uid).await? else {
                        return Ok(Completion {
                            uid,
                            revision: 0,
                            own_writes: OwnWrites::default(),
                            action: Action::AwaitChange,
                            failures: 0,
                        });
                    };
                    let revision = resource.metadata.revision;
                    let writes = Arc::new(tokio::sync::Mutex::new(OwnWrites::default()));
                    let store = Arc::new(ObservedStore {
                        inner: store,
                        uid,
                        writes: writes.clone(),
                    });
                    let (action, failures) =
                        match reconciler.reconcile(resource.clone(), store).await {
                            Ok(action) => (action, 0),
                            Err(error) => {
                                let failures = failures.saturating_add(1);
                                tracing::warn!(%error, failures, "reconciliation failed");
                                (
                                    reconciler.error_policy(&resource, &error, failures),
                                    failures,
                                )
                            }
                        };
                    tracing::info!(
                        duration_ms = start.elapsed().as_secs_f64() * 1000.0,
                        ?action,
                        failures,
                        "reconciliation completed"
                    );
                    let own_writes = std::mem::take(&mut *writes.lock().await);
                    Ok(Completion {
                        uid,
                        revision,
                        own_writes,
                        action,
                        failures,
                    })
                }
                .instrument(span),
            );
        }
    }

    async fn complete(&mut self, completion: Completion) -> Result<(), RuntimeError> {
        let Completion {
            uid,
            revision,
            own_writes,
            action,
            failures,
        } = completion;
        self.active.remove(&uid);
        let external_primary = self.pending_primary.remove(&uid).is_some_and(|revisions| {
            revisions
                .iter()
                .any(|value| !own_writes.status_revisions.contains(value))
        });
        if external_primary || own_writes.needs_requeue {
            self.queue.schedule(uid, Instant::now());
        }
        // Acknowledge status revisions produced through the supplied store. This
        // also suppresses their late buffered notifications. Related triggers keep
        // their independent queue entries and still override delayed work.
        let revision = own_writes
            .status_revisions
            .into_iter()
            .max()
            .unwrap_or(revision)
            .max(revision);
        if let Some(seen) = self.seen.get_mut(&uid) {
            *seen = (*seen).max(revision);
        }
        if failures == 0 {
            self.failures.remove(&uid);
        } else {
            self.failures.insert(uid, failures);
        }
        self.completed = self.completed.saturating_add(1);
        // Persist the preemption as well as retaining it in the live queue, so a
        // restart cannot restore a delay that an external trigger already beat.
        let action = match action {
            Action::RequeueAfter(_) if self.queue.contains(uid) => Action::RequeueNow,
            action => action,
        };
        match action {
            Action::AwaitChange => {
                self.controller
                    .store
                    .clear_schedule(&self.controller.name, uid)
                    .await?;
            }
            Action::RequeueAfter(delay) => self.schedule(uid, revision, failures, delay).await?,
            Action::RequeueNow => {
                self.schedule(uid, revision, failures, Duration::ZERO)
                    .await?;
            }
        }
        tracing::debug!(controller = %self.controller.name, reconcile_count = self.completed, queue_depth = self.queue.len(), active = self.active.len(), "controller progress");
        Ok(())
    }

    async fn schedule(
        &mut self,
        uid: ResourceId,
        revision: u64,
        failures: u32,
        delay: Duration,
    ) -> Result<(), RuntimeError> {
        let due = deadline(delay)?;
        let delta = chrono::TimeDelta::from_std(delay)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        let due_at = Utc::now()
            .checked_add_signed(delta)
            .ok_or_else(|| RuntimeError::Invalid("schedule exceeds UTC timestamp range".into()))?;
        self.controller
            .store
            .save_schedule(
                &self.controller.name,
                Schedule {
                    uid,
                    revision,
                    due_at,
                    failures,
                },
            )
            .await?;
        self.queue.schedule(uid, due);
        tracing::debug!(controller = %self.controller.name, resource = %uid, %due_at, failures, "work scheduled");
        Ok(())
    }

    async fn drive(
        &mut self,
        watches: &mut SelectAll<Triggers>,
        shutdown: &CancellationToken,
    ) -> Result<(), RuntimeError> {
        let mut resync = tokio::time::interval(self.controller.config.resync_interval);
        resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            self.dispatch();
            let due = if self.active.len() < self.controller.concurrency() {
                self.queue.next(&self.active)
            } else {
                None
            };
            tokio::select! {
                () = shutdown.cancelled() => return Ok(()),
                result = concurrency_changed(&mut self.controller.concurrency) => result?,
                event = watches.next() => match event {
                    Some(Ok(trigger)) => self.trigger(trigger).await?,
                    Some(Err(error)) => return Err(error.into()),
                    None => return Err(RuntimeError::WatchClosed(self.controller.name.clone())),
                },
                result = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    if let Some(result) = result { self.complete(result??).await?; }
                },
                _ = resync.tick() => self.scan(false).await?,
                () = wait_until(due) => {},
            }
        }
    }

    async fn drain(&mut self) -> Result<(), RuntimeError> {
        let mut failure = None;
        while let Some(result) = self.tasks.join_next().await {
            let result = match result {
                Ok(Ok(completion)) => self.complete(completion).await,
                Ok(Err(error)) => Err(error),
                Err(error) => Err(error.into()),
            };
            if let Err(error) = result {
                tracing::error!(%error, "reconciliation failed while draining");
                if failure.is_none() {
                    failure = Some(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

fn deadline(delay: Duration) -> Result<Instant, RuntimeError> {
    Instant::now()
        .checked_add(delay)
        .ok_or_else(|| RuntimeError::Invalid("schedule exceeds monotonic timer range".into()))
}

async fn concurrency_changed(
    limit: &mut Option<watch::Receiver<NonZeroUsize>>,
) -> Result<(), RuntimeError> {
    match limit {
        Some(limit) => limit
            .changed()
            .await
            .map_err(|_| RuntimeError::Invalid("Controller worker-limit channel closed".into())),
        None => std::future::pending().await,
    }
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "controller_tests.rs"]
mod tests;
