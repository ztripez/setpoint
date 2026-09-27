use super::*;
use crate::{MemoryStore, Mutation, Resource, async_trait};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Value(u32);

impl ResourceSpec for Value {
    const KIND: &'static str = "SilentWatchValue";
    type Status = ();
}

struct Observer(mpsc::UnboundedSender<u32>);

#[async_trait]
impl Reconciler<Value> for Observer {
    type Error = StoreError;

    async fn reconcile(
        &self,
        resource: Resource<Value>,
        _: Arc<dyn Store<Value>>,
    ) -> Result<Action, StoreError> {
        self.0
            .send(resource.spec.0)
            .map_err(|error| StoreError::Invalid(error.to_string()))?;
        Ok(Action::AwaitChange)
    }
}

#[tokio::test(start_paused = true)]
async fn periodic_scan_recovers_changes_when_notifications_are_silent() -> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Value>::new()?);
    let resource = store.create(Value(1), None).await?;
    let (send, mut observed) = mpsc::unbounded_channel();
    let controller =
        Controller::new("silent", store.clone(), Observer(send)).with_config(ControllerConfig {
            concurrency: 1,
            resync_interval: Duration::from_secs(1),
        });
    let mut runner = Runner::new(controller);
    runner.recover().await?;
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let task = tokio::spawn(async move {
        // Deliberately withhold every watch notification, including resyncs.
        let mut watches = SelectAll::new();
        watches.push(futures::stream::pending::<Result<Trigger, StoreError>>().boxed());
        let result = runner.drive(&mut watches, &stop).await;
        result.and(runner.drain().await)
    });
    assert_eq!(observed.recv().await, Some(1));
    // Allow the interval's initial tick to complete before changing the resource.
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(observed.try_recv().is_err());
    store
        .mutate(
            resource.metadata.uid,
            resource.metadata.revision,
            Mutation::Spec(Value(2)),
        )
        .await?;
    let recovered = tokio::time::timeout(Duration::from_secs(2), observed.recv()).await;
    shutdown.cancel();
    task.await??;
    assert_eq!(recovered?, Some(2));
    Ok(())
}
