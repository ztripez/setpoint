//! Non-media snapshot transitions through persisted resources.
use anyhow::Context;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use setpoint::{Action, Mutation, Resource, ResourceSpec, SqliteStore, Store, StoreError};
use setpoint_snapshot::{Observation, Policy, Snapshot, next, reconcile, until};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Document {
    revision: u64,
    interval: Option<u64>,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Status {
    text: Option<String>,
    generation: Option<u64>,
    fetched_at: Option<DateTime<Utc>>,
    retry_at: Option<DateTime<Utc>>,
    error: Option<String>,
}
impl ResourceSpec for Document {
    const KIND: &'static str = "example/DocumentSnapshot";
    type Status = Status;
}
impl Snapshot for Document {
    type Payload = String;
    fn observation(status: &Status) -> Observation {
        Observation {
            generation: status.generation,
            fetched_at: status.fetched_at,
            retry_at: status.retry_at,
            failed: status.error.is_some(),
        }
    }
    fn interval(&self) -> Option<Duration> {
        self.interval.map(Duration::from_secs)
    }
    fn refreshed(&self, text: String, generation: u64, at: DateTime<Utc>) -> Status {
        Status {
            text: Some(text),
            generation: Some(generation),
            fetched_at: Some(at),
            retry_at: None,
            error: None,
        }
    }
    fn failed(status: &mut Status, message: String, retry_at: DateTime<Utc>) {
        status.error = Some(message);
        status.retry_at = Some(retry_at);
    }
}
fn policy() -> Policy {
    Policy {
        retry_delay: Duration::from_secs(30),
        event_source: "documents/snapshot",
        reason: "DocumentFetched",
    }
}
fn classify(error: &StoreError) -> Option<String> {
    match error {
        StoreError::Invalid(message) if message.starts_with("provider:") => Some(message.clone()),
        _ => None,
    }
}
async fn forbidden(_: Document) -> Result<String, StoreError> {
    Err(StoreError::Invalid("fetch must not run".into()))
}
async fn read(
    store: &SqliteStore<Document>,
    resource: &Resource<Document>,
) -> anyhow::Result<Resource<Document>> {
    store.get(resource.metadata.uid).await?.context("document")
}
async fn edit(
    store: &SqliteStore<Document>,
    resource: &Resource<Document>,
) -> anyhow::Result<Resource<Document>> {
    let mut spec = resource.spec.clone();
    spec.revision += 1;
    store
        .mutate(
            resource.metadata.uid,
            resource.metadata.revision,
            Mutation::Spec(spec),
        )
        .await?
        .context("edited document")
}

#[tokio::test]
async fn last_good_payload_and_cooldown_survive_reopen_and_new_intent_recovers()
-> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("snapshots.sqlite");
    let store = SqliteStore::<Document>::open(&path).await?;
    let request = store
        .create(
            Document {
                revision: 0,
                interval: None,
            },
            None,
        )
        .await?;
    assert_eq!(
        reconcile(
            request.clone(),
            &store,
            &policy(),
            |_| async { Ok("first".into()) },
            classify
        )
        .await?,
        Action::AwaitChange
    );
    let ready = read(&store, &request).await?;
    assert_eq!(ready.status.data.text.as_deref(), Some("first"));
    assert_eq!(
        reconcile(ready.clone(), &store, &policy(), forbidden, classify).await?,
        Action::AwaitChange
    );
    let changed = edit(&store, &ready).await?;
    let action = reconcile(
        changed,
        &store,
        &policy(),
        |_| async { Err(StoreError::Invalid("provider: unavailable".into())) },
        classify,
    )
    .await?;
    assert_eq!(action, Action::RequeueAfter(Duration::from_secs(30)));
    let failed = read(&store, &ready).await?;
    assert_eq!(failed.status.data.text, ready.status.data.text);
    assert_eq!(failed.status.data.generation, ready.status.data.generation);
    assert_eq!(failed.status.data.fetched_at, ready.status.data.fetched_at);
    assert!(failed.status.data.error.is_some());
    drop(store);
    let store = SqliteStore::<Document>::open(&path).await?;
    assert_eq!(read(&store, &failed).await?, failed);
    assert!(matches!(
        reconcile(failed.clone(), &store, &policy(), forbidden, classify).await?,
        Action::RequeueAfter(_)
    ));
    assert_eq!(read(&store, &failed).await?, failed);
    let changed = edit(&store, &failed).await?;
    reconcile(
        changed,
        &store,
        &policy(),
        |_| async { Ok("recovered".into()) },
        classify,
    )
    .await?;
    let recovered = read(&store, &failed).await?;
    assert_eq!(recovered.status.data.text.as_deref(), Some("recovered"));
    assert_eq!(
        recovered.status.data.generation,
        Some(recovered.metadata.generation)
    );
    assert!(recovered.status.data.retry_at.is_none());
    assert!(recovered.status.data.error.is_none());
    let events = store.events(Some(recovered.metadata.uid)).await?;
    assert_eq!(events.len(), 3);
    assert!(
        events
            .iter()
            .all(|event| event.source == "documents/snapshot")
    );
    Ok(())
}

#[tokio::test]
async fn operational_errors_and_stale_fetches_cannot_replace_the_checkpoint() -> anyhow::Result<()>
{
    let dir = tempfile::tempdir()?;
    let store = SqliteStore::<Document>::open(dir.path().join("snapshots.sqlite")).await?;
    let request = store
        .create(
            Document {
                revision: 0,
                interval: None,
            },
            None,
        )
        .await?;
    assert!(
        reconcile(request.clone(), &store, &policy(), forbidden, classify)
            .await
            .is_err()
    );
    assert_eq!(read(&store, &request).await?, request);
    let result = reconcile(
        request.clone(),
        &store,
        &policy(),
        |_| async {
            store
                .mutate(
                    request.metadata.uid,
                    request.metadata.revision,
                    Mutation::Spec(Document {
                        revision: 1,
                        interval: None,
                    }),
                )
                .await?;
            Ok("obsolete".into())
        },
        classify,
    )
    .await;
    assert!(matches!(result, Err(StoreError::Conflict { .. })));
    let current = read(&store, &request).await?;
    assert_eq!(current.spec.revision, 1);
    assert_eq!(current.status.data, Status::default());
    assert_eq!(
        store.events(Some(current.metadata.uid)).await?,
        [] as [setpoint::Event; 0]
    );
    let mut deleting = current.clone();
    deleting.metadata.deletion_timestamp = Some(Utc::now());
    assert_eq!(
        reconcile(deleting, &store, &policy(), forbidden, classify).await?,
        Action::AwaitChange
    );
    Ok(())
}

#[tokio::test]
async fn periodic_refresh_uses_persisted_success_time() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = SqliteStore::<Document>::open(dir.path().join("snapshots.sqlite")).await?;
    let request = store
        .create(
            Document {
                revision: 0,
                interval: Some(90),
            },
            None,
        )
        .await?;
    assert_eq!(
        reconcile(
            request.clone(),
            &store,
            &policy(),
            |_| async { Ok("one".into()) },
            classify
        )
        .await?,
        Action::RequeueAfter(Duration::from_secs(90))
    );
    let ready = read(&store, &request).await?;
    assert!(matches!(
        reconcile(ready.clone(), &store, &policy(), forbidden, classify).await?,
        Action::RequeueAfter(_)
    ));
    let mut status = ready.status.clone();
    status.data.fetched_at = Some(Utc::now() - chrono::Duration::seconds(91));
    let due = store
        .mutate(
            ready.metadata.uid,
            ready.metadata.revision,
            Mutation::Status(status),
        )
        .await?
        .context("due snapshot")?;
    reconcile(
        due,
        &store,
        &policy(),
        |_| async { Ok("two".into()) },
        classify,
    )
    .await?;
    assert_eq!(
        read(&store, &request).await?.status.data.text.as_deref(),
        Some("two")
    );
    Ok(())
}

#[test]
fn deadlines_are_explicit_and_overflow_is_visible() -> anyhow::Result<()> {
    let now = Utc::now();
    assert_eq!(next(None, None, now)?, Action::AwaitChange);
    assert_eq!(
        next(None, Some(Duration::from_secs(1)), now)?,
        Action::RequeueNow
    );
    assert_eq!(until(now, now), Action::RequeueNow);
    assert_eq!(
        until(now - chrono::Duration::seconds(1), now),
        Action::RequeueNow
    );
    assert!(
        next(
            Some(DateTime::<Utc>::MAX_UTC),
            Some(Duration::from_secs(1)),
            now
        )
        .is_err()
    );
    assert!(next(Some(now), Some(Duration::MAX), now).is_err());
    Ok(())
}
