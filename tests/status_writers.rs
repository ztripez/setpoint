//! Independent controllers must reread after conflicts instead of losing observations.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, Backoff, CancellationToken, Controller, MemoryStore, Mutation, Reconciler, Resource,
    ResourceSpec, Runtime, Store, StoreError, async_trait,
};
use tokio::sync::{Barrier, mpsc};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Shared;

impl ResourceSpec for Shared {
    const KIND: &'static str = "Shared";
    type Status = Observed;
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Observed {
    left: bool,
    right: bool,
}

enum Side {
    Left,
    Right,
}

struct Writer {
    side: Side,
    first: AtomicBool,
    barrier: Arc<Barrier>,
    conflicts: Arc<AtomicUsize>,
    committed: mpsc::UnboundedSender<()>,
}

#[async_trait]
impl Reconciler<Shared> for Writer {
    type Error = StoreError;

    async fn reconcile(
        &self,
        mut resource: Resource<Shared>,
        store: Arc<dyn Store<Shared>>,
    ) -> Result<Action, StoreError> {
        if self.first.swap(false, Ordering::SeqCst) {
            self.barrier.wait().await;
        }
        let field = match self.side {
            Side::Left => &mut resource.status.data.left,
            Side::Right => &mut resource.status.data.right,
        };
        if *field {
            return Ok(Action::AwaitChange);
        }
        *field = true;
        store
            .mutate(
                resource.metadata.uid,
                resource.metadata.revision,
                Mutation::Status(resource.status),
            )
            .await?;
        self.committed
            .send(())
            .map_err(|error| StoreError::Invalid(error.to_string()))?;
        Ok(Action::AwaitChange)
    }

    fn error_policy(
        &self,
        _resource: &Resource<Shared>,
        error: &StoreError,
        failures: u32,
    ) -> Action {
        if matches!(error, StoreError::Conflict { .. }) {
            self.conflicts.fetch_add(1, Ordering::SeqCst);
        }
        Backoff::default().action(failures)
    }
}

async fn competing_writers(store: Arc<dyn Store<Shared>>) -> anyhow::Result<()> {
    let resource = store.create(Shared, None).await?;
    let barrier = Arc::new(Barrier::new(2));
    let conflicts = Arc::new(AtomicUsize::new(0));
    let (committed, mut commits) = mpsc::unbounded_channel();
    let shutdown = CancellationToken::new();
    let mut runtime = Runtime::new();
    for (name, side) in [("left", Side::Left), ("right", Side::Right)] {
        runtime.register(Controller::new(
            name,
            store.clone(),
            Writer {
                side,
                first: AtomicBool::new(true),
                barrier: barrier.clone(),
                conflicts: conflicts.clone(),
                committed: committed.clone(),
            },
        ))?;
    }
    let task = tokio::spawn(runtime.run(shutdown.clone()));
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(3), commits.recv())
            .await?
            .context("writer stopped")?;
    }
    shutdown.cancel();
    task.await??;
    let resource = store
        .get(resource.metadata.uid)
        .await?
        .context("resource missing")?;
    assert_eq!(
        resource.status.data,
        Observed {
            left: true,
            right: true
        }
    );
    assert_eq!(
        (resource.metadata.generation, resource.metadata.revision),
        (1, 3)
    );
    assert_eq!(conflicts.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn memory_competing_controllers_preserve_both_observations() -> anyhow::Result<()> {
    competing_writers(Arc::new(MemoryStore::new()?)).await
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_competing_controllers_preserve_both_observations() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    competing_writers(Arc::new(
        setpoint::SqliteStore::open(dir.path().join("state.sqlite")).await?,
    ))
    .await
}
