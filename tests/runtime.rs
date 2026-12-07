//! Scheduling, concurrency, dependency wakeups, recovery, and shutdown behavior.

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, CancellationToken, Controller, ControllerConfig, MemoryStore, Mutation, Reconciler,
    Resource, ResourceSpec, Runtime, Schedule, Store, async_trait,
};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Number(u32);

impl ResourceSpec for Number {
    const KIND: &'static str = "Number";
    type Status = ();
}

#[derive(Debug, thiserror::Error)]
#[error("injected reconcile failure")]
struct Failed;

struct Call {
    resource: Resource<Number>,
    reply: oneshot::Sender<Result<Action, Failed>>,
}

struct Probe(mpsc::UnboundedSender<Call>);

#[async_trait]
impl Reconciler<Number> for Probe {
    type Error = Failed;

    async fn reconcile(
        &self,
        resource: Resource<Number>,
        _store: Arc<dyn Store<Number>>,
    ) -> Result<Action, Failed> {
        let (reply, result) = oneshot::channel();
        self.0.send(Call { resource, reply }).map_err(|_| Failed)?;
        result.await.map_err(|_| Failed)?
    }
}

fn answer(call: Call, action: Action) -> anyhow::Result<()> {
    call.reply
        .send(Ok(action))
        .map_err(|_| anyhow::anyhow!("reconciler stopped before reply"))
}

async fn next_call(calls: &mut mpsc::UnboundedReceiver<Call>) -> anyhow::Result<Call> {
    tokio::time::timeout(Duration::from_secs(5), calls.recv())
        .await?
        .context("controller ended")
}

async fn wait_schedule(store: &dyn Store<Number>) -> anyhow::Result<Schedule> {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(schedule) = store.schedules("probe").await?.into_iter().next() {
                return Ok(schedule);
            }
            tokio::task::yield_now().await;
        }
    })
    .await?
}

#[tokio::test]
async fn burst_deduplication_latest_state_and_no_concurrent_resource_pair() -> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Number>::with_watch_capacity(2)?);
    let mut first = store.create(Number(0), None).await?;
    let second = store.create(Number(0), None).await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(
        Controller::new("probe", store.clone(), Probe(send)).with_config(ControllerConfig {
            concurrency: 2,
            ..ControllerConfig::default()
        }),
    )?;
    let task = tokio::spawn(runtime.run(stop.clone()));
    let a = next_call(&mut calls).await?;
    let b = next_call(&mut calls).await?;
    assert_ne!(a.resource.metadata.uid, b.resource.metadata.uid);
    assert!([a.resource.metadata.uid, b.resource.metadata.uid].contains(&second.metadata.uid));
    for n in 1..=20 {
        first = store
            .mutate(
                first.metadata.uid,
                first.metadata.revision,
                Mutation::Spec(Number(n)),
            )
            .await?
            .context("updated")?;
    }
    // With both workers held, a burst must not start another call for either key.
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(calls.try_recv().is_err());
    answer(a, Action::AwaitChange)?;
    answer(b, Action::AwaitChange)?;
    let latest = next_call(&mut calls).await?;
    assert_eq!(latest.resource.metadata.uid, first.metadata.uid);
    assert_eq!(latest.resource.spec, Number(20));
    assert_eq!(latest.resource.metadata.generation, 21);
    stop.cancel();
    answer(latest, Action::AwaitChange)?;
    tokio::time::timeout(Duration::from_secs(2), task).await???;
    assert!(calls.try_recv().is_err());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn retry_backoff_delayed_requeue_and_reset_after_success() -> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Number>::new()?);
    store.create(Number(1), None).await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new("probe", store.clone(), Probe(send)))?;
    let task = tokio::spawn(runtime.run(stop.clone()));
    let first = next_call(&mut calls).await?;
    let start = tokio::time::Instant::now();
    first
        .reply
        .send(Err(Failed))
        .map_err(|_| anyhow::anyhow!("reply failed"))?;
    assert_eq!(wait_schedule(store.as_ref()).await?.failures, 1);
    let second = next_call(&mut calls).await?;
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    second
        .reply
        .send(Err(Failed))
        .map_err(|_| anyhow::anyhow!("reply failed"))?;
    let third = next_call(&mut calls).await?;
    assert_eq!(start.elapsed(), Duration::from_secs(3));
    answer(third, Action::RequeueAfter(Duration::from_secs(4)))?;
    let fourth = next_call(&mut calls).await?;
    assert_eq!(start.elapsed(), Duration::from_secs(7));
    fourth
        .reply
        .send(Err(Failed))
        .map_err(|_| anyhow::anyhow!("reply failed"))?;
    let fifth = next_call(&mut calls).await?;
    assert_eq!(start.elapsed(), Duration::from_secs(8));
    stop.cancel();
    answer(fifth, Action::AwaitChange)?;
    task.await??;
    assert_eq!(store.schedules("probe").await?.len(), 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn persisted_deadline_is_respected_but_changed_revision_wakes_immediately()
-> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Number>::new()?);
    let resource = store.create(Number(1), None).await?;
    store
        .save_schedule(
            "probe",
            Schedule {
                uid: resource.metadata.uid,
                revision: 1,
                due_at: Utc::now() + chrono::TimeDelta::hours(1),
                failures: 4,
            },
        )
        .await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new("probe", store.clone(), Probe(send)))?;
    let task = tokio::spawn(runtime.run(stop.clone()));
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(calls.try_recv().is_err());
    store
        .mutate(resource.metadata.uid, 1, Mutation::Spec(Number(2)))
        .await?;
    let call = next_call(&mut calls).await?;
    assert_eq!(call.resource.spec, Number(2));
    stop.cancel();
    answer(call, Action::AwaitChange)?;
    task.await??;
    Ok(())
}

#[tokio::test]
async fn related_resource_changes_wake_primary_and_shutdown_drains_active_work()
-> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Number>::new()?);
    let related = MemoryStore::<Number>::new()?;
    let resource = store.create(Number(1), None).await?;
    let uid = resource.metadata.uid;
    let (send, mut calls) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(
        Controller::new("probe", store, Probe(send))
            .watches(related.watch().await?, move |_| vec![uid]),
    )?;
    let task = tokio::spawn(runtime.run(stop.clone()));
    let first = next_call(&mut calls).await?;
    related.create(Number(99), None).await?;
    answer(first, Action::AwaitChange)?;
    let second = next_call(&mut calls).await?;
    assert_eq!(second.resource.metadata.uid, uid);
    stop.cancel();
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(!task.is_finished());
    answer(second, Action::RequeueAfter(Duration::from_secs(60)))?;
    task.await??;
    Ok(())
}

#[tokio::test]
async fn duplicate_registration_and_closed_watch_fail_loudly() -> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Number>::new()?);
    let (send, _calls) = mpsc::unbounded_channel();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new("probe", store.clone(), Probe(send.clone())))?;
    assert!(
        runtime
            .register(Controller::new("probe", store.clone(), Probe(send.clone())))
            .is_err()
    );
    let mut runtime = Runtime::new();
    runtime.register(
        Controller::new("probe", store, Probe(send))
            .watches(Box::pin(futures::stream::empty()), |_| vec![]),
    )?;
    assert!(
        matches!(runtime.run(CancellationToken::new()).await, Err(setpoint::RuntimeError::WatchClosed(name)) if name == "probe")
    );
    Ok(())
}

#[tokio::test]
async fn fatal_watch_error_stops_peers_before_draining_active_work() -> anyhow::Result<()> {
    let broken_store = Arc::new(MemoryStore::<Number>::new()?);
    let peer_store = Arc::new(MemoryStore::<Number>::new()?);
    broken_store.create(Number(1), None).await?;
    peer_store.create(Number(2), None).await?;
    let (broken_send, mut broken_calls) = mpsc::unbounded_channel();
    let (peer_send, mut peer_calls) = mpsc::unbounded_channel();
    let (fail, failure) = oneshot::channel();
    let watch = Box::pin(futures::stream::once(async move {
        failure
            .await
            .map_err(|error| setpoint::StoreError::Invalid(error.to_string()))?;
        Err(setpoint::StoreError::Invalid(
            "injected watch failure".into(),
        ))
    }));
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(
        Controller::new("broken", broken_store, Probe(broken_send)).watches(watch, |_| vec![]),
    )?;
    runtime.register(Controller::new("peer", peer_store, Probe(peer_send)))?;
    let task = tokio::spawn(runtime.run(stop.clone()));
    let active = next_call(&mut broken_calls).await?;
    answer(next_call(&mut peer_calls).await?, Action::AwaitChange)?;
    fail.send(())
        .map_err(|()| anyhow::anyhow!("watch already stopped"))?;
    // The peer owns its only sender. Closing this channel proves that it stopped
    // before the failed controller's still-active reconcile was allowed to finish.
    let peer_stopped = tokio::time::timeout(Duration::from_secs(2), peer_calls.recv()).await;
    assert!(!task.is_finished(), "active work must still be drained");
    answer(active, Action::AwaitChange)?;
    stop.cancel();
    assert!(task.await?.is_err());
    assert!(
        matches!(peer_stopped, Ok(None)),
        "peer remained running during failure drain"
    );
    Ok(())
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_runtime_restart_recovers_an_offline_spec_change() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let store = Arc::new(setpoint::SqliteStore::<Number>::open(&path).await?);
    let resource = store.create(Number(1), None).await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new("probe", store.clone(), Probe(send)))?;
    let task = tokio::spawn(runtime.run(stop.clone()));
    let call = next_call(&mut calls).await?;
    stop.cancel();
    answer(call, Action::RequeueAfter(Duration::from_secs(3600)))?;
    task.await??;
    assert_eq!(store.schedules("probe").await?.len(), 1);
    drop(store);

    let store = Arc::new(setpoint::SqliteStore::<Number>::open(&path).await?);
    store
        .mutate(resource.metadata.uid, 1, Mutation::Spec(Number(2)))
        .await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new("probe", store, Probe(send)))?;
    let task = tokio::spawn(runtime.run(stop.clone()));
    let call = next_call(&mut calls).await?;
    assert_eq!(call.resource.spec, Number(2));
    stop.cancel();
    answer(call, Action::AwaitChange)?;
    task.await??;
    Ok(())
}
