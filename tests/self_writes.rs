//! A controller's own progress mutations must not override its chosen retry deadline.

use anyhow::Context;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, CancellationToken, Controller, Event, MemoryStore, Mutation, Reconciler, Resource,
    ResourceSpec, Runtime, Status, Store, StoreError, async_trait,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Work(u32);
impl ResourceSpec for Work {
    const KIND: &'static str = "test/Work";
    type Status = u64;
}
struct Call {
    resource: Resource<Work>,
    reply: oneshot::Sender<Result<Action, StoreError>>,
}
struct Writer(mpsc::UnboundedSender<Call>);
#[async_trait]
impl Reconciler<Work> for Writer {
    type Error = StoreError;
    async fn reconcile(
        &self,
        resource: Resource<Work>,
        store: Arc<dyn Store<Work>>,
    ) -> Result<Action, StoreError> {
        let resource = store
            .mutate(
                resource.metadata.uid,
                resource.metadata.revision,
                Mutation::StatusWithEvent {
                    status: Status {
                        observed_generation: resource.metadata.generation,
                        data: resource.status.data + 1,
                        ..Status::default()
                    },
                    event: Event::new(
                        resource.reference(),
                        "progress",
                        "Progress",
                        "Recorded progress",
                    ),
                },
            )
            .await?
            .ok_or(StoreError::NotFound(resource.metadata.uid))?;
        let (reply, result) = oneshot::channel();
        self.0
            .send(Call { resource, reply })
            .map_err(|_| StoreError::Invalid("test receiver closed".into()))?;
        result
            .await
            .map_err(|_| StoreError::Invalid("test reply closed".into()))?
    }
}
async fn call(calls: &mut mpsc::UnboundedReceiver<Call>) -> anyhow::Result<Call> {
    tokio::time::timeout(Duration::from_secs(5), calls.recv())
        .await?
        .context("controller ended")
}
fn reply(call: Call, result: Result<Action, StoreError>) -> anyhow::Result<()> {
    call.reply
        .send(result)
        .map_err(|_| anyhow::anyhow!("controller stopped"))
}

#[tokio::test(start_paused = true)]
async fn own_progress_preserves_backoff_and_persists_acknowledged_revision() -> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Work>::new()?);
    store.create(Work(1), None).await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new("progress", store.clone(), Writer(send)))?;
    let stop = CancellationToken::new();
    let task = tokio::spawn(runtime.run(stop.clone()));
    let first = call(&mut calls).await?;
    let start = tokio::time::Instant::now();
    reply(first, Err(StoreError::Invalid("injected failure".into())))?;
    let second = call(&mut calls).await?;
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert_eq!(second.resource.status.data, 2);
    reply(second, Ok(Action::RequeueAfter(Duration::from_secs(60))))?;
    for _ in 0..30 {
        tokio::task::yield_now().await;
    }
    let schedule = store
        .schedules("progress")
        .await?
        .pop()
        .context("missing schedule")?;
    assert_eq!(schedule.revision, 3);
    assert!(calls.try_recv().is_err());
    stop.cancel();
    task.await??;

    // Reopening a logical runtime must retain the acknowledged status revision's
    // deadline; an external edit must still override that persisted delay.
    let (send, mut calls) = mpsc::unbounded_channel();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new("progress", store.clone(), Writer(send)))?;
    let stop = CancellationToken::new();
    let task = tokio::spawn(runtime.run(stop.clone()));
    tokio::time::advance(Duration::from_secs(30)).await;
    for _ in 0..30 {
        tokio::task::yield_now().await;
    }
    assert!(calls.try_recv().is_err());
    let current = store.list().await?.pop().context("work missing")?;
    store
        .mutate(
            current.metadata.uid,
            current.metadata.revision,
            Mutation::Spec(Work(9)),
        )
        .await?;
    let resumed = call(&mut calls).await?;
    assert_eq!(resumed.resource.spec, Work(9));
    stop.cancel();
    reply(resumed, Ok(Action::AwaitChange))?;
    task.await??;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn external_primary_and_related_changes_still_override_own_write_delay() -> anyhow::Result<()>
{
    let store = Arc::new(MemoryStore::<Work>::new()?);
    let related = MemoryStore::<Work>::new()?;
    let item = store.create(Work(1), None).await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let mut runtime = Runtime::new();
    runtime.register(
        Controller::new("progress", store.clone(), Writer(send))
            .watches(related.watch().await?.skip(1).boxed(), move |_| {
                vec![item.metadata.uid]
            }),
    )?;
    let stop = CancellationToken::new();
    let task = tokio::spawn(runtime.run(stop.clone()));
    let first = call(&mut calls).await?;
    store
        .mutate(
            first.resource.metadata.uid,
            first.resource.metadata.revision,
            Mutation::Spec(Work(2)),
        )
        .await?;
    let start = tokio::time::Instant::now();
    reply(first, Ok(Action::RequeueAfter(Duration::from_secs(60))))?;
    let second = call(&mut calls).await?;
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(second.resource.spec, Work(2));
    related.create(Work(3), None).await?;
    reply(second, Ok(Action::RequeueAfter(Duration::from_secs(60))))?;
    let third = call(&mut calls).await?;
    assert_eq!(start.elapsed(), Duration::ZERO);
    stop.cancel();
    reply(third, Ok(Action::AwaitChange))?;
    task.await??;
    Ok(())
}

struct IntentWriter(mpsc::UnboundedSender<Call>);
#[async_trait]
impl Reconciler<Work> for IntentWriter {
    type Error = StoreError;
    async fn reconcile(
        &self,
        mut resource: Resource<Work>,
        store: Arc<dyn Store<Work>>,
    ) -> Result<Action, StoreError> {
        if resource.spec == Work(1) {
            resource = store
                .mutate(
                    resource.metadata.uid,
                    resource.metadata.revision,
                    Mutation::Spec(Work(2)),
                )
                .await?
                .ok_or(StoreError::NotFound(resource.metadata.uid))?;
        }
        Writer(self.0.clone()).reconcile(resource, store).await
    }
}

#[tokio::test(start_paused = true)]
async fn own_spec_changes_are_not_hidden_by_a_following_status_write() -> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Work>::new()?);
    store.create(Work(1), None).await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new(
        "progress",
        store.clone(),
        IntentWriter(send),
    ))?;
    let stop = CancellationToken::new();
    let task = tokio::spawn(runtime.run(stop.clone()));
    let first = call(&mut calls).await?;
    let start = tokio::time::Instant::now();
    reply(first, Ok(Action::RequeueAfter(Duration::from_secs(60))))?;
    let second = call(&mut calls).await?;
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(second.resource.spec, Work(2));
    let schedule = store
        .schedules("progress")
        .await?
        .pop()
        .context("missing immediate schedule")?;
    assert!(schedule.due_at <= chrono::Utc::now());
    stop.cancel();
    reply(second, Ok(Action::AwaitChange))?;
    task.await??;
    Ok(())
}
