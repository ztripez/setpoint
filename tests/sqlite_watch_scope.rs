//! Cross-connection notifications must represent changes to the watched resource kind.
#![cfg(feature = "sqlite")]

use std::time::Duration;

use anyhow::Context;
use chrono::Utc;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use setpoint::{Event, Mutation, ResourceSpec, Schedule, SqliteStore, Store, WatchEvent};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Item(u32);
impl ResourceSpec for Item {
    const KIND: &'static str = "WatchItem";
    type Status = ();
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Other(u32);
impl ResourceSpec for Other {
    const KIND: &'static str = "OtherWatchItem";
    type Status = ();
}

async fn non_resource_write(schedule: bool) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let writer = SqliteStore::<Item>::open(&path).await?;
    let item = writer.create(Item(1), None).await?;
    let reader = SqliteStore::<Item>::open(&path).await?;
    let mut watch = reader.watch().await?;
    assert_eq!(watch.next().await.context("initial")??, WatchEvent::Resync);
    if schedule {
        writer
            .save_schedule(
                "retry",
                Schedule {
                    uid: item.metadata.uid,
                    revision: item.metadata.revision,
                    due_at: Utc::now(),
                    failures: 1,
                },
            )
            .await?;
    } else {
        writer
            .emit(Event::new(item.reference(), "test", "History", "recorded"))
            .await?;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(600), watch.next())
            .await
            .is_err(),
        "schedule/history writes must not invalidate an unchanged resource"
    );
    assert_eq!(reader.get(item.metadata.uid).await?, Some(item));
    Ok(())
}

#[tokio::test]
async fn external_retry_schedule_does_not_notify_resource_watch() -> anyhow::Result<()> {
    non_resource_write(true).await
}

#[tokio::test]
async fn external_history_does_not_notify_resource_watch() -> anyhow::Result<()> {
    non_resource_write(false).await
}

#[tokio::test]
async fn other_kind_writes_do_not_notify_resource_watch() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let reader = SqliteStore::<Item>::open(&path).await?;
    let writer = SqliteStore::<Other>::open(&path).await?;
    let mut watch = reader.watch().await?;
    assert_eq!(watch.next().await.context("initial")??, WatchEvent::Resync);
    writer.create(Other(1), None).await?;
    assert!(
        tokio::time::timeout(Duration::from_millis(600), watch.next())
            .await
            .is_err(),
        "a different resource kind must not invalidate this watch"
    );
    Ok(())
}

#[tokio::test]
async fn external_resource_create_update_and_delete_still_notify() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let reader = SqliteStore::<Item>::open(&path).await?;
    let writer = SqliteStore::<Item>::open(&path).await?;
    let mut watch = reader.watch().await?;
    assert_eq!(watch.next().await.context("initial")??, WatchEvent::Resync);
    let item = writer.create(Item(1), None).await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await?
            .context("created")??,
        WatchEvent::Resync
    );
    let updated = writer
        .mutate(
            item.metadata.uid,
            item.metadata.revision,
            Mutation::Spec(Item(2)),
        )
        .await?
        .context("updated")?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await?
            .context("updated")??,
        WatchEvent::Resync
    );
    writer
        .mutate(
            updated.metadata.uid,
            updated.metadata.revision,
            Mutation::Delete,
        )
        .await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await?
            .context("deleted")??,
        WatchEvent::Resync
    );
    Ok(())
}

#[tokio::test]
async fn local_notification_does_not_make_later_history_look_like_a_change() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let local = SqliteStore::<Item>::open(&path).await?;
    let external = SqliteStore::<Item>::open(&path).await?;
    let mut watch = local.watch().await?;
    watch.next().await.context("initial")??;
    let item = local.create(Item(1), None).await?;
    assert_eq!(
        watch.next().await.context("local create")??,
        WatchEvent::Added(item.reference())
    );
    external
        .emit(Event::new(item.reference(), "test", "History", "recorded"))
        .await?;
    assert!(
        tokio::time::timeout(Duration::from_millis(600), watch.next())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn local_notification_does_not_hide_external_change_to_another_resource() -> anyhow::Result<()>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let local = SqliteStore::<Item>::open(&path).await?;
    let external = SqliteStore::<Item>::open(&path).await?;
    let other = local.create(Item(1), None).await?;
    let mut watch = local.watch().await?;
    watch.next().await.context("initial")??;
    let item = local.create(Item(2), None).await?;
    external
        .mutate(
            other.metadata.uid,
            other.metadata.revision,
            Mutation::Spec(Item(3)),
        )
        .await?;
    assert_eq!(
        watch.next().await.context("local create")??,
        WatchEvent::Added(item.reference())
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await?
            .context("external change")??,
        WatchEvent::Resync
    );
    assert_eq!(
        local.get(other.metadata.uid).await?.context("other")?.spec,
        Item(3)
    );
    Ok(())
}

#[path = "sqlite_watch_scope/runtime.rs"]
mod runtime;
