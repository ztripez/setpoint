//! End-to-end `FileReplica` convergence and independent-process restart acceptance.
#![cfg(feature = "sqlite")]

#[path = "../examples/support/replica.rs"]
mod replica;

use std::{path::Path, process::Command, sync::Arc, time::Duration};

use anyhow::Context;
use replica::{FileReplica, ReplicaController};
use setpoint::{
    CancellationToken, Controller, Mutation, Reconciler, ResourceId, Runtime, SqliteStore, Store,
};

async fn wait_ready(
    store: &dyn Store<FileReplica>,
    uid: ResourceId,
    destination: &Path,
) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let resource = store.get(uid).await?.context("resource disappeared")?;
            if resource.status.observed_generation == resource.metadata.generation
                && tokio::fs::read(destination).await.ok().as_deref() == Some(b"contents")
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?
}

#[tokio::test]
async fn live_controller_repairs_external_deletion_updates_destination_and_finalizes()
-> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("source");
    let destination = dir.path().join("replica");
    let moved = dir.path().join("moved");
    tokio::fs::write(&source, b"contents").await?;
    let store = Arc::new(SqliteStore::open(dir.path().join("state.sqlite")).await?);
    let resource = store
        .create(
            FileReplica {
                source: source.clone(),
                destination: destination.clone(),
            },
            None,
        )
        .await?;
    let uid = resource.metadata.uid;
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new(
        "file-replica",
        store.clone(),
        ReplicaController {
            poll_interval: Duration::from_millis(20),
        },
    ))?;
    let task = tokio::spawn(runtime.run(stop.clone()));
    wait_ready(store.as_ref(), uid, &destination).await?;
    let before = store.get(uid).await?.context("ready")?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        store.get(uid).await?.context("stable")?.metadata.revision,
        before.metadata.revision
    );
    assert_eq!(store.events(Some(uid)).await?.len(), 1);
    tokio::fs::remove_file(&destination).await?;
    wait_ready(store.as_ref(), uid, &destination).await?;
    let resource = store.get(uid).await?.context("repaired")?;
    store
        .mutate(
            uid,
            resource.metadata.revision,
            Mutation::Spec(FileReplica {
                source: source.clone(),
                destination: moved.clone(),
            }),
        )
        .await?;
    wait_ready(store.as_ref(), uid, &moved).await?;
    assert!(!destination.exists());
    let resource = store.get(uid).await?.context("moved")?;
    store
        .mutate(uid, resource.metadata.revision, Mutation::Delete)
        .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.get(uid).await?.is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert!(!moved.exists());
    assert!(source.exists());
    stop.cancel();
    task.await??;
    Ok(())
}

// Invoked by restart_step in a fresh OS process. With no environment it is a no-op
// test. Every step opens and closes its own database and Tokio runtime.
#[test]
fn process_worker() -> anyhow::Result<()> {
    let Some(database) = std::env::var_os("SETPOINT_ACCEPTANCE_DATABASE") else {
        return Ok(());
    };
    let uid = ResourceId::parse_str(&std::env::var("SETPOINT_ACCEPTANCE_UID")?)?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let store = Arc::new(SqliteStore::<FileReplica>::open(database).await?);
        if let Some(resource) = store.get(uid).await? {
            ReplicaController {
                poll_interval: Duration::from_secs(1),
            }
            .reconcile(resource, store)
            .await?;
        }
        Ok(())
    })
}

fn restart_step(database: &Path, uid: ResourceId) -> anyhow::Result<()> {
    let output = Command::new(std::env::current_exe()?)
        .args(["--exact", "process_worker", "--nocapture"])
        .env("SETPOINT_ACCEPTANCE_DATABASE", database)
        .env("SETPOINT_ACCEPTANCE_UID", uid.to_string())
        .output()?;
    anyhow::ensure!(
        output.status.success(),
        "restart worker failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn every_durable_lifecycle_step_survives_a_new_process() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let database = dir.path().join("state.sqlite");
    let source = dir.path().join("source");
    let destination = dir.path().join("replica");
    let moved = dir.path().join("moved");
    std::fs::write(&source, b"contents")?;
    let runtime = tokio::runtime::Runtime::new()?;
    let uid = runtime.block_on(async {
        Ok::<_, anyhow::Error>(
            SqliteStore::open(&database)
                .await?
                .create(
                    FileReplica {
                        source: source.clone(),
                        destination: destination.clone(),
                    },
                    None,
                )
                .await?
                .metadata
                .uid,
        )
    })?;
    restart_step(&database, uid)?; // Persist finalizer.
    restart_step(&database, uid)?; // Persist ownership before the first filesystem write.
    assert!(!destination.exists());
    // Represents interruption during a write, before the status commit.
    std::fs::write(&destination, b"part")?;
    restart_step(&database, uid)?;
    assert_eq!(std::fs::read(&destination)?, b"contents");
    let stable_revision = runtime.block_on(async {
        Ok::<_, anyhow::Error>(
            SqliteStore::<FileReplica>::open(&database)
                .await?
                .get(uid)
                .await?
                .context("ready")?
                .metadata
                .revision,
        )
    })?;
    restart_step(&database, uid)?;
    runtime.block_on(async {
        let store = SqliteStore::<FileReplica>::open(&database).await?;
        let current = store.get(uid).await?.context("current")?;
        assert_eq!(current.metadata.revision, stable_revision);
        store
            .mutate(
                uid,
                current.metadata.revision,
                Mutation::Spec(FileReplica {
                    source: source.clone(),
                    destination: moved.clone(),
                }),
            )
            .await?;
        Ok::<_, anyhow::Error>(())
    })?;
    restart_step(&database, uid)?; // Both paths are durably tracked.
    std::fs::remove_file(&destination)?; // Interruption after unlink, before checkpoint.
    restart_step(&database, uid)?;
    restart_step(&database, uid)?;
    assert_eq!(std::fs::read(&moved)?, b"contents");
    assert!(!destination.exists());
    std::fs::remove_file(&moved)?;
    restart_step(&database, uid)?; // Restart repairs external deletion.
    assert_eq!(std::fs::read(&moved)?, b"contents");
    runtime.block_on(async {
        let store = SqliteStore::<FileReplica>::open(&database).await?;
        let current = store.get(uid).await?.context("current")?;
        store
            .mutate(uid, current.metadata.revision, Mutation::Delete)
            .await?;
        Ok::<_, anyhow::Error>(())
    })?;
    std::fs::remove_file(&moved)?; // Cleanup repeated after an interrupted deletion.
    restart_step(&database, uid)?; // Forget cleaned path.
    restart_step(&database, uid)?; // Remove finalizer and resource.
    runtime.block_on(async {
        let store = SqliteStore::<FileReplica>::open(&database).await?;
        assert!(store.get(uid).await?.is_none());
        assert_ne!(store.events(Some(uid)).await?.len(), 0);
        Ok::<_, anyhow::Error>(())
    })?;
    assert_eq!(std::fs::read(&source)?, b"contents");
    Ok(())
}

#[tokio::test]
async fn deletion_during_each_creation_phase_leaves_no_managed_file() -> anyhow::Result<()> {
    for steps in 0..=4 {
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("source");
        let destination = dir.path().join("replica");
        tokio::fs::write(&source, b"contents").await?;
        let store = Arc::new(SqliteStore::open(dir.path().join("state.sqlite")).await?);
        let resource = store
            .create(
                FileReplica {
                    source: source.clone(),
                    destination: destination.clone(),
                },
                None,
            )
            .await?;
        let uid = resource.metadata.uid;
        let reconciler = ReplicaController {
            poll_interval: Duration::from_secs(1),
        };
        for _ in 0..steps {
            reconciler
                .reconcile(
                    store.get(uid).await?.context("before delete")?,
                    store.clone(),
                )
                .await?;
        }
        let current = store.get(uid).await?.context("current")?;
        store
            .mutate(uid, current.metadata.revision, Mutation::Delete)
            .await?;
        for _ in 0..3 {
            if let Some(current) = store.get(uid).await? {
                reconciler.reconcile(current, store.clone()).await?;
            }
        }
        assert!(store.get(uid).await?.is_none(), "creation step {steps}");
        assert!(!destination.exists(), "creation step {steps}");
        assert!(source.exists());
    }
    Ok(())
}
