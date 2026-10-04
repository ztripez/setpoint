//! Retry deadlines must not be preempted by the controller's own durable schedule.
use super::*;
use setpoint::{
    Action, CancellationToken, Controller, Reconciler, Resource, Runtime, StoreError, async_trait,
};
use std::sync::Arc;
use tokio::sync::mpsc;

struct Fails(mpsc::UnboundedSender<()>);
#[async_trait]
impl Reconciler<Item> for Fails {
    type Error = StoreError;
    async fn reconcile(
        &self,
        _resource: Resource<Item>,
        _store: Arc<dyn Store<Item>>,
    ) -> Result<Action, StoreError> {
        self.0
            .send(())
            .map_err(|error| StoreError::Invalid(error.to_string()))?;
        Err(StoreError::Invalid("injected retryable failure".into()))
    }
}

#[tokio::test]
async fn schedule_writes_do_not_preempt_retry_backoff_through_a_related_watch() -> anyhow::Result<()>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let primary = Arc::new(SqliteStore::<Item>::open(&path).await?);
    primary.create(Item(1), None).await?;
    let related = SqliteStore::<Other>::open(&path).await?;
    let (send, mut calls) = mpsc::unbounded_channel();
    let mut runtime = Runtime::new();
    runtime.register(
        Controller::new("retry", primary.clone(), Fails(send)).watches_all(related.watch().await?),
    )?;
    let stop = CancellationToken::new();
    let task = tokio::spawn(runtime.run(stop.clone()));
    let first = tokio::time::timeout(Duration::from_secs(5), calls.recv()).await;
    if first.is_err() || first.as_ref().is_ok_and(Option::is_none) {
        stop.cancel();
        task.await??;
        anyhow::bail!("controller did not start");
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.cancel();
    task.await??;
    let mut count = 1;
    while calls.try_recv().is_ok() {
        count += 1;
    }
    // An initial related resync may preempt once; schedule-only writes must not
    // sustain retries every 250 ms instead of the 1/2/4-second backoff.
    assert!(count <= 3, "observed {count} retries in two seconds");
    assert_eq!(primary.schedules("retry").await?.len(), 1);
    Ok(())
}
