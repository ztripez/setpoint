//! Parent/job coordination, changed intent, restart adoption, and deletion while pending.

#[path = "../examples/support/jobs.rs"]
mod jobs;

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use jobs::{JobPhase, RequestController, RequestPhase, SquareJob, SquareRequest};
use setpoint::{
    CancellationToken, MemoryStore, Mutation, Reconciler, ResourceId, Store, StoreError,
};

async fn wait_for_job(
    jobs: &dyn Store<SquareJob>,
    parent: ResourceId,
    generation: u64,
) -> anyhow::Result<ResourceId> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let list = jobs.list().await?;
            if let [job] = list.as_slice()
                && job.spec.parent == parent
                && job.spec.parent_generation == generation
                && matches!(job.status.data, JobPhase::Running { .. })
            {
                return Ok(job.metadata.uid);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?
}

async fn wait_complete(
    requests: &dyn Store<SquareRequest>,
    uid: ResourceId,
    generation: u64,
) -> anyhow::Result<RequestPhase> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = requests.get(uid).await?.context("request disappeared")?;
            if current.status.observed_generation == generation
                && matches!(current.status.data, RequestPhase::Complete { .. })
            {
                return Ok(current.status.data);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?
}

async fn update(
    requests: &dyn Store<SquareRequest>,
    uid: ResourceId,
    mutation: Mutation<SquareRequest>,
) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = requests.get(uid).await?.context("request disappeared")?;
            match requests
                .mutate(uid, current.metadata.revision, mutation.clone())
                .await
            {
                Ok(_) => return Ok(()),
                Err(StoreError::Conflict { .. }) => tokio::task::yield_now().await,
                Err(error) => return Err(error.into()),
            }
        }
    })
    .await?
}

async fn changed_intent_and_restart(
    requests: Arc<dyn Store<SquareRequest>>,
    jobs: Arc<dyn Store<SquareJob>>,
) -> anyhow::Result<()> {
    let parent = requests.create(SquareRequest { value: 3 }, None).await?;
    let uid = parent.metadata.uid;
    let shutdown = CancellationToken::new();
    let runtime = jobs::runtime(requests.clone(), jobs.clone(), Duration::from_secs(2)).await?;
    let task = tokio::spawn(runtime.run(shutdown));
    let obsolete = wait_for_job(jobs.as_ref(), uid, 1).await?;
    update(
        requests.as_ref(),
        uid,
        Mutation::Spec(SquareRequest { value: 7 }),
    )
    .await?;
    let current = wait_for_job(jobs.as_ref(), uid, 2).await?;
    assert_ne!(obsolete, current);
    assert!(jobs.get(obsolete).await?.is_none());
    task.abort();
    assert!(matches!(task.await, Err(error) if error.is_cancelled()));

    let shutdown = CancellationToken::new();
    let runtime = jobs::runtime(requests.clone(), jobs.clone(), Duration::from_secs(2)).await?;
    let task = tokio::spawn(runtime.run(shutdown.clone()));
    let completed = wait_complete(requests.as_ref(), uid, 2).await?;
    assert_eq!(
        completed,
        RequestPhase::Complete {
            job: current,
            result: 49
        }
    );
    assert_eq!(jobs.list().await?.len(), 1);
    shutdown.cancel();
    task.await??;
    Ok(())
}

async fn deletes_pending_job(
    requests: Arc<dyn Store<SquareRequest>>,
    jobs: Arc<dyn Store<SquareJob>>,
) -> anyhow::Result<()> {
    let parent = requests.create(SquareRequest { value: 5 }, None).await?;
    let uid = parent.metadata.uid;
    let shutdown = CancellationToken::new();
    let runtime = jobs::runtime(requests.clone(), jobs.clone(), Duration::from_secs(3600)).await?;
    let task = tokio::spawn(runtime.run(shutdown.clone()));
    wait_for_job(jobs.as_ref(), uid, 1).await?;
    update(requests.as_ref(), uid, Mutation::Delete).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while requests.get(uid).await?.is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert_eq!(jobs.list().await?.len(), 0);
    assert_eq!(jobs.schedules("square-jobs").await?.len(), 0);
    shutdown.cancel();
    task.await??;
    Ok(())
}

#[tokio::test]
async fn memory_parent_adopts_the_current_job_after_restart() -> anyhow::Result<()> {
    changed_intent_and_restart(Arc::new(MemoryStore::new()?), Arc::new(MemoryStore::new()?)).await
}

#[tokio::test]
async fn memory_parent_deletion_cancels_pending_work() -> anyhow::Result<()> {
    deletes_pending_job(Arc::new(MemoryStore::new()?), Arc::new(MemoryStore::new()?)).await
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_parent_adopts_the_current_job_after_restart() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    changed_intent_and_restart(
        Arc::new(setpoint::SqliteStore::open(&path).await?),
        Arc::new(setpoint::SqliteStore::open(&path).await?),
    )
    .await
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_parent_deletion_cancels_pending_work() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    deletes_pending_job(
        Arc::new(setpoint::SqliteStore::open(&path).await?),
        Arc::new(setpoint::SqliteStore::open(&path).await?),
    )
    .await
}

#[tokio::test]
async fn restart_between_job_creation_and_parent_status_adopts_existing_job() -> anyhow::Result<()>
{
    let requests = Arc::new(MemoryStore::new()?);
    let jobs = Arc::new(MemoryStore::<SquareJob>::new()?);
    let parent = requests.create(SquareRequest { value: 4 }, None).await?;
    let uid = parent.metadata.uid;
    let reconciler = RequestController { jobs: jobs.clone() };
    for _ in 0..2 {
        reconciler
            .reconcile(
                requests.get(uid).await?.context("parent")?,
                requests.clone(),
            )
            .await?;
    }
    assert_eq!(
        requests.get(uid).await?.context("parent")?.status.data,
        RequestPhase::Pending
    );
    let existing = jobs
        .list()
        .await?
        .into_iter()
        .next()
        .context("created job")?
        .metadata
        .uid;
    let shutdown = CancellationToken::new();
    let runtime = jobs::runtime(requests.clone(), jobs.clone(), Duration::ZERO).await?;
    let task = tokio::spawn(runtime.run(shutdown.clone()));
    assert_eq!(
        wait_complete(requests.as_ref(), uid, 1).await?,
        RequestPhase::Complete {
            job: existing,
            result: 16
        }
    );
    assert_eq!(jobs.list().await?.len(), 1);
    shutdown.cancel();
    task.await??;
    Ok(())
}
