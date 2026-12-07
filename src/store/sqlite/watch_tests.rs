use std::{sync::atomic::Ordering, time::Duration};

use anyhow::Context;
use futures::StreamExt;
use serde::{Deserialize, Serialize};

use super::*;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Item(u32);
impl ResourceSpec for Item {
    const KIND: &'static str = "PollItem";
    type Status = ();
}

#[tokio::test]
async fn idle_polling_does_not_multiply_with_subscribers() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let store = SqliteStore::<Item>::open(directory.path().join("state.sqlite")).await?;
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..64 {
        let mut stream = store.watch().await?;
        assert_eq!(
            stream.next().await.context("initial event")??,
            WatchEvent::Resync
        );
        tasks.spawn(async move { stream.next().await });
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    store.version_reads.store(0, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        tasks.try_join_next().is_none(),
        "idle subscriptions must remain open and quiet"
    );
    let reads = store.version_reads.load(Ordering::Relaxed);
    eprintln!("64 idle subscribers: {reads} version reads in 600 ms");
    assert!(
        (1..=4).contains(&reads),
        "64 idle subscribers performed {reads} version reads in 600 ms"
    );
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    Ok(())
}

#[tokio::test]
async fn polling_stops_without_subscribers_and_restarts_for_new_ones() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("state.sqlite");
    let store = SqliteStore::<Item>::open(&path).await?;
    let external = SqliteStore::<Item>::open(&path).await?;
    let first = store.watch().await?;
    let second = store.clone().watch().await?;
    let driver = store.version_poll.lock().await.clone();
    drop(first);
    assert!(
        driver.upgrade().is_some(),
        "remaining subscription keeps poll alive"
    );
    drop(second);
    assert!(
        driver.upgrade().is_none(),
        "last subscription releases poll driver"
    );
    // An already-started blocking read may finish, but no new timer work may start.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let reads = store.version_reads.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(store.version_reads.load(Ordering::Relaxed), reads);
    let mut reopened = store.watch().await?;
    assert_eq!(
        reopened.next().await.context("initial")??,
        WatchEvent::Resync
    );
    external.create(Item(1), None).await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), reopened.next())
            .await?
            .context("external create")??,
        WatchEvent::Resync
    );
    Ok(())
}

#[tokio::test]
async fn temporarily_unpolled_subscribers_observe_external_changes() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("state.sqlite");
    let store = SqliteStore::<Item>::open(&path).await?;
    let external = SqliteStore::<Item>::open(&path).await?;
    let mut subscriptions = Vec::new();
    for _ in 0..16 {
        let mut stream = store.watch().await?;
        stream.next().await.context("initial")??;
        subscriptions.push(stream);
    }
    external.create(Item(1), None).await?;
    tokio::time::sleep(Duration::from_millis(350)).await;
    for mut stream in subscriptions {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await?
                .context("change")??,
            WatchEvent::Resync
        );
    }
    Ok(())
}

#[tokio::test]
async fn poll_failure_reaches_every_subscriber_with_its_source() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let store = SqliteStore::<Item>::open(directory.path().join("state.sqlite")).await?;
    let mut first = store.watch().await?;
    let mut second = store.watch().await?;
    first.next().await.context("initial")??;
    second.next().await.context("initial")??;
    let error = store
        .call::<()>(|_| panic!("intentional worker panic"))
        .await;
    assert!(matches!(error, Err(StoreError::Worker(_))));
    for mut stream in [first, second] {
        let error = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await?
            .context("failure")?;
        assert!(
            matches!(error, Err(StoreError::Watch(source)) if matches!(source.as_ref(), StoreError::Poisoned))
        );
        assert!(stream.next().await.is_none(), "failed watch must terminate");
    }
    assert!(matches!(store.watch().await, Err(StoreError::Poisoned)));
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Other(u32);
impl ResourceSpec for Other {
    const KIND: &'static str = "OtherPollItem";
    type Status = ();
}

#[tokio::test]
async fn unrelated_writes_do_not_multiply_revision_queries_with_subscribers() -> anyhow::Result<()>
{
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("state.sqlite");
    let store = SqliteStore::<Item>::open(&path).await?;
    let external = SqliteStore::<Item>::open(&path).await?;
    let other = SqliteStore::<Other>::open(&path).await?;
    let item = external.create(Item(1), None).await?;
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..64 {
        let mut stream = store.watch().await?;
        assert_eq!(stream.next().await.context("initial")??, WatchEvent::Resync);
        tasks.spawn(async move { stream.next().await });
    }
    store.revision_reads.store(0, Ordering::Relaxed);
    for i in 0..12 {
        match i % 3 {
            0 => {
                external
                    .save_schedule(
                        "retry",
                        Schedule {
                            uid: item.metadata.uid,
                            revision: item.metadata.revision,
                            due_at: chrono::Utc::now(),
                            failures: 0,
                        },
                    )
                    .await?;
            }
            1 => {
                external
                    .emit(Event::new(
                        item.reference(),
                        "test",
                        "History",
                        "unchanged resource",
                    ))
                    .await?;
            }
            _ => {
                other.create(Other(i), None).await?;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        tasks.try_join_next().is_none(),
        "unrelated writes must not wake consumers"
    );
    let reads = store.revision_reads.load(Ordering::Relaxed);
    eprintln!("64 subscribers with unrelated writes: {reads} revision reads in 600 ms");
    assert!(
        (1..=5).contains(&reads),
        "revision checks must be shared, observed {reads}"
    );
    external
        .mutate(
            item.metadata.uid,
            item.metadata.revision,
            Mutation::Spec(Item(2)),
        )
        .await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(result) = tasks.join_next().await {
            assert_eq!(result?.context("changed resource")??, WatchEvent::Resync);
        }
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn external_deletion_of_a_locally_created_resource_still_notifies() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("state.sqlite");
    let local = SqliteStore::<Item>::open(&path).await?;
    let external = SqliteStore::<Item>::open(&path).await?;
    let mut stream = local.watch().await?;
    assert_eq!(stream.next().await.context("initial")??, WatchEvent::Resync);
    let item = local.create(Item(1), None).await?;
    assert_eq!(
        stream.next().await.context("local create")??,
        WatchEvent::Added(item.reference())
    );
    external
        .mutate(item.metadata.uid, item.metadata.revision, Mutation::Delete)
        .await?;
    // The shared poll's original snapshot and the post-delete snapshot are both
    // empty, but this subscriber has already observed the local creation.
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(750), stream.next())
            .await?
            .context("external deletion")??,
        WatchEvent::Resync
    );
    assert!(local.get(item.metadata.uid).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn local_notification_lag_cannot_hide_external_batch_deletion() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("state.sqlite");
    let local = SqliteStore::<Item>::open(&path).await?;
    let external = SqliteStore::<Item>::open(&path).await?;
    let mut stream = local.watch().await?;
    stream.next().await.context("initial")??;
    // The consumer observes each addition, while the poller's local notification
    // buffer overflows. No external commit occurs until the batch deletion.
    for value in 0..300 {
        let item = local.create(Item(value), None).await?;
        assert_eq!(
            stream.next().await.context("local create")??,
            WatchEvent::Added(item.reference())
        );
    }
    // One external transaction removes all fixture resources (none has a finalizer).
    // Both shared snapshots are empty even if the driver polls during creation.
    external
        .call(|connection| {
            connection.execute("DELETE FROM resources WHERE kind = ?1", [Item::KIND])?;
            Ok(())
        })
        .await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await?
            .context("batch deletion")??,
        WatchEvent::Resync
    );
    assert_eq!(local.list().await?.len(), 0);
    Ok(())
}
