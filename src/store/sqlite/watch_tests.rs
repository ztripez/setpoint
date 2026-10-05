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
