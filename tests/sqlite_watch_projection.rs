//! Watches compare canonical revisions without invoking application payload decoders.
#![cfg(feature = "sqlite")]
use anyhow::Context;
use futures::StreamExt;
use serde::{Deserialize, Deserializer, Serialize};
use setpoint::{Event, Mutation, ResourceSpec, SqliteStore, Store, WatchEvent};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
static DECODED: AtomicUsize = AtomicUsize::new(0);
#[derive(Clone, Debug, PartialEq, Serialize)]
struct Payload(String);
impl<'de> Deserialize<'de> for Payload {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        DECODED.fetch_add(1, Ordering::SeqCst);
        Ok(Self(text))
    }
}
impl ResourceSpec for Payload {
    const KIND: &'static str = "WatchProjection";
    type Status = ();
}
#[tokio::test]
async fn revision_observation_never_decodes_application_payloads() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("state.sqlite");
    let store = SqliteStore::<Payload>::open(&path).await?;
    let external = SqliteStore::<Payload>::open(&path).await?;
    let item = store
        .create(Payload("large payload".repeat(100_000)), None)
        .await?;
    DECODED.store(0, Ordering::SeqCst);
    let mut watch = store.watch().await?;
    assert_eq!(watch.next().await.context("initial")??, WatchEvent::Resync);
    assert_eq!(
        DECODED.load(Ordering::SeqCst),
        0,
        "initial watch snapshot must only read revisions"
    );
    external
        .emit(Event::new(
            item.reference(),
            "test",
            "Checkpoint",
            "no resource change",
        ))
        .await?;
    assert!(
        tokio::time::timeout(Duration::from_millis(600), watch.next())
            .await
            .is_err()
    );
    assert_eq!(
        DECODED.load(Ordering::SeqCst),
        0,
        "history polling must not decode payloads"
    );
    let added = store.create(Payload("second".into()), None).await?;
    assert_eq!(
        watch.next().await.context("local create")??,
        WatchEvent::Added(added.reference())
    );
    assert_eq!(
        DECODED.load(Ordering::SeqCst),
        0,
        "local acknowledgement must only read the affected revision"
    );
    external
        .mutate(
            added.metadata.uid,
            added.metadata.revision,
            Mutation::Spec(Payload("updated".into())),
        )
        .await?;
    DECODED.store(0, Ordering::SeqCst);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await?
            .context("external change")??,
        WatchEvent::Resync
    );
    assert_eq!(
        DECODED.load(Ordering::SeqCst),
        0,
        "external polling must only read revisions"
    );
    // Ordinary reads retain full typed decoding and validation.
    assert_eq!(store.get(item.metadata.uid).await?, Some(item));
    assert_eq!(DECODED.load(Ordering::SeqCst), 1);
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Plain(u32);
impl ResourceSpec for Plain {
    const KIND: &'static str = "WatchProjectionPlain";
    type Status = ();
}
#[tokio::test]
async fn existing_v1_database_gains_covering_index_without_rewriting_resources()
-> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("state.sqlite");
    let store = SqliteStore::<Plain>::open(&path).await?;
    let item = store.create(Plain(42), None).await?;
    drop(store);
    let connection = rusqlite::Connection::open(&path)?;
    connection.execute_batch("DROP INDEX resources_watch_revision;")?;
    let before: String = connection.query_row("SELECT body FROM resources", [], |r| r.get(0))?;
    let reopened = SqliteStore::<Plain>::open(&path).await?;
    assert_eq!(reopened.get(item.metadata.uid).await?, Some(item.clone()));
    let after: String = connection.query_row("SELECT body FROM resources", [], |r| r.get(0))?;
    assert_eq!(before, after);
    assert_eq!(
        connection.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))?,
        1
    );
    for query in [
        "EXPLAIN QUERY PLAN SELECT uid, body -> '$.metadata.revision' FROM resources INDEXED BY resources_watch_revision WHERE kind = 'WatchProjectionPlain' ORDER BY uid",
        "EXPLAIN QUERY PLAN SELECT body -> '$.metadata.revision' FROM resources INDEXED BY resources_watch_revision WHERE kind = 'WatchProjectionPlain' AND uid = 'unused'",
    ] {
        let plan: String = connection.query_row(query, [], |r| r.get(3))?;
        assert!(
            plan.contains("COVERING INDEX resources_watch_revision"),
            "{plan}"
        );
    }
    // SQL writers of the pre-index schema still maintain the derived index automatically.
    let mut maximum = item;
    maximum.metadata.revision = u64::MAX;
    connection.execute(
        "UPDATE resources SET body = ?1",
        [serde_json::to_string(&maximum)?],
    )?;
    let revision: String = connection.query_row(
        "SELECT body -> '$.metadata.revision' FROM resources INDEXED BY resources_watch_revision",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(revision, u64::MAX.to_string());
    let mut watch = reopened.watch().await?;
    assert_eq!(
        watch.next().await.context("maximum revision")??,
        WatchEvent::Resync
    );
    assert_eq!(reopened.get(maximum.metadata.uid).await?, Some(maximum));
    connection.execute(
        "UPDATE resources SET body = json_set(body, '$.metadata.revision', 'invalid')",
        [],
    )?;
    assert!(
        reopened.watch().await.is_err(),
        "malformed revisions must fail visibly"
    );
    Ok(())
}
