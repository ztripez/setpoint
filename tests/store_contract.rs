//! Shared backend contract, persistence, concurrency, and notification tests.

use std::sync::Arc;
#[cfg(feature = "sqlite")]
use std::time::Duration;

use anyhow::Context;
use chrono::Utc;
use futures::{FutureExt, StreamExt};
use serde::{Deserialize, Serialize};
use setpoint::{
    Condition, ConditionStatus, Event, MemoryStore, Mutation, ResourceSpec, Schedule, Status,
    Store, StoreError, WatchEvent,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Counter(u32);

impl ResourceSpec for Counter {
    const KIND: &'static str = "Counter";
    type Status = u32;
}

async fn mutation_contract(store: &dyn Store<Counter>) -> anyhow::Result<setpoint::ResourceId> {
    let mut watch = store.watch().await?;
    assert_eq!(
        watch.next().await.context("initial notification")??,
        WatchEvent::Resync
    );
    let created = store.create(Counter(1), Some("test".into())).await?;
    let uid = created.metadata.uid;
    assert_eq!(
        (created.metadata.generation, created.metadata.revision),
        (1, 1)
    );
    assert_eq!(
        watch.next().await.context("create notification")??,
        WatchEvent::Added(created.reference())
    );
    let unchanged = store
        .mutate(uid, 1, Mutation::Spec(Counter(1)))
        .await?
        .context("no-op")?;
    assert_eq!(unchanged, created);
    // SQLite's first poll may be ready, but no mutation notification should appear.
    assert!(watch.next().now_or_never().is_none());

    let changed = store
        .mutate(uid, 1, Mutation::Spec(Counter(2)))
        .await?
        .context("updated resource")?;
    assert_eq!(
        (changed.metadata.generation, changed.metadata.revision),
        (2, 2)
    );
    assert!(matches!(
        store.mutate(uid, 1, Mutation::Spec(Counter(2))).await,
        Err(StoreError::Conflict {
            expected: 1,
            actual: 2,
            ..
        })
    ));
    let status = Status {
        observed_generation: 2,
        data: 20,
        conditions: vec![],
    };
    let observed = store
        .mutate(uid, 2, Mutation::Status(status.clone()))
        .await?
        .context("status")?;
    assert_eq!(
        (observed.metadata.generation, observed.metadata.revision),
        (2, 3)
    );
    assert_eq!(
        store.mutate(uid, 3, Mutation::Status(status)).await?,
        Some(observed)
    );
    assert!(matches!(
        store
            .mutate(
                uid,
                3,
                Mutation::Status(Status {
                    observed_generation: 3,
                    ..Status::default()
                })
            )
            .await,
        Err(StoreError::Invalid(_))
    ));

    // Only one writer can commit against revision 3, even with independent tasks.
    let (a, b) = tokio::join!(
        store.mutate(uid, 3, Mutation::Spec(Counter(3))),
        store.mutate(uid, 3, Mutation::Spec(Counter(4)))
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    assert!(
        matches!(a, Err(StoreError::Conflict { .. }))
            || matches!(b, Err(StoreError::Conflict { .. }))
    );

    Ok(uid)
}

async fn lifecycle_contract(
    store: &dyn Store<Counter>,
    uid: setpoint::ResourceId,
) -> anyhow::Result<()> {
    let current = store.get(uid).await?.context("current")?;
    let current = store
        .mutate(
            uid,
            current.metadata.revision,
            Mutation::AddFinalizer("first".into()),
        )
        .await?
        .context("first finalizer")?;
    let current = store
        .mutate(
            uid,
            current.metadata.revision,
            Mutation::AddFinalizer("second".into()),
        )
        .await?
        .context("second finalizer")?;
    store
        .emit(Event::new(
            current.reference(),
            "contract",
            "Created",
            "history survives deletion",
        ))
        .await?;
    store
        .save_schedule(
            "controller",
            Schedule {
                uid,
                revision: current.metadata.revision,
                due_at: Utc::now(),
                failures: 2,
            },
        )
        .await?;
    let deleting = store
        .mutate(uid, current.metadata.revision, Mutation::Delete)
        .await?
        .context("deleting")?;
    assert!(deleting.metadata.deletion_timestamp.is_some());
    assert_eq!(deleting.metadata.generation, current.metadata.generation);
    assert_eq!(
        store
            .mutate(uid, deleting.metadata.revision, Mutation::Delete)
            .await?,
        Some(deleting.clone())
    );
    assert!(matches!(
        store
            .mutate(
                uid,
                deleting.metadata.revision,
                Mutation::AddFinalizer("third".into())
            )
            .await,
        Err(StoreError::Deleting(_))
    ));
    assert!(matches!(
        store
            .mutate(uid, deleting.metadata.revision, Mutation::Spec(Counter(5)))
            .await,
        Err(StoreError::Deleting(_))
    ));
    let deleting = store
        .mutate(
            uid,
            deleting.metadata.revision,
            Mutation::RemoveFinalizer("first".into()),
        )
        .await?
        .context("still deleting")?;
    assert!(
        store
            .mutate(
                uid,
                deleting.metadata.revision,
                Mutation::RemoveFinalizer("second".into())
            )
            .await?
            .is_none()
    );
    assert!(store.get(uid).await?.is_none());
    assert_eq!(store.schedules("controller").await?.len(), 0);
    assert_eq!(store.events(Some(uid)).await?.len(), 1);
    let immediate = store.create(Counter(0), None).await?;
    assert!(
        store
            .mutate(immediate.metadata.uid, 1, Mutation::Delete)
            .await?
            .is_none()
    );
    assert_eq!(store.list().await?.len(), 0);
    Ok(())
}

async fn contract(store: Arc<dyn Store<Counter>>) -> anyhow::Result<()> {
    let uid = mutation_contract(store.as_ref()).await?;
    lifecycle_contract(store.as_ref(), uid).await?;
    finalizer_races(store.as_ref()).await
}

async fn finalizer_races(store: &dyn Store<Counter>) -> anyhow::Result<()> {
    let resource = store.create(Counter(0), None).await?;
    let uid = resource.metadata.uid;
    let (registered, deleted) = tokio::join!(
        store.mutate(uid, 1, Mutation::AddFinalizer("owner".into())),
        store.mutate(uid, 1, Mutation::Delete),
    );
    match (registered, deleted) {
        (Ok(Some(resource)), Err(StoreError::Conflict { .. })) => {
            assert!(resource.metadata.finalizers.contains("owner"));
            let deleting = store
                .mutate(uid, resource.metadata.revision, Mutation::Delete)
                .await?
                .context("finalizer must retain resource")?;
            assert!(
                store
                    .mutate(
                        uid,
                        deleting.metadata.revision,
                        Mutation::RemoveFinalizer("owner".into())
                    )
                    .await?
                    .is_none()
            );
        }
        (Err(StoreError::NotFound(_)), Ok(None)) => {}
        outcome => anyhow::bail!("invalid concurrent finalizer/delete result: {outcome:?}"),
    }
    assert!(store.get(uid).await?.is_none());

    let mut resource = store.create(Counter(1), None).await?;
    for name in ["first", "second"] {
        resource = store
            .mutate(
                resource.metadata.uid,
                resource.metadata.revision,
                Mutation::AddFinalizer(name.into()),
            )
            .await?
            .context("registered")?;
    }
    let uid = resource.metadata.uid;
    let deleting = store
        .mutate(uid, resource.metadata.revision, Mutation::Delete)
        .await?
        .context("deleting")?;
    let (first, second) = tokio::join!(
        store.mutate(
            uid,
            deleting.metadata.revision,
            Mutation::RemoveFinalizer("first".into())
        ),
        store.mutate(
            uid,
            deleting.metadata.revision,
            Mutation::RemoveFinalizer("second".into())
        ),
    );
    assert!(matches!(
        (first, second),
        (Ok(Some(_)), Err(StoreError::Conflict { .. }))
            | (Err(StoreError::Conflict { .. }), Ok(Some(_)))
    ));
    let remaining = store
        .get(uid)
        .await?
        .context("other finalizer must retain resource")?;
    assert_eq!(remaining.metadata.finalizers.len(), 1);
    let name = remaining
        .metadata
        .finalizers
        .iter()
        .next()
        .context("remaining finalizer")?
        .clone();
    assert!(
        store
            .mutate(
                uid,
                remaining.metadata.revision,
                Mutation::RemoveFinalizer(name)
            )
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn memory_contract() -> anyhow::Result<()> {
    contract(Arc::new(MemoryStore::new()?)).await
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_contract() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    contract(Arc::new(
        setpoint::SqliteStore::open(dir.path().join("state.sqlite")).await?,
    ))
    .await
}

#[tokio::test]
async fn lag_is_an_explicit_resync_and_no_op_writes_are_quiet() -> anyhow::Result<()> {
    let store = MemoryStore::with_watch_capacity(2)?;
    let mut watch = store.watch().await?;
    watch.next().await.context("initial resync")??;
    for n in 0..10 {
        store.create(Counter(n), None).await?;
    }
    assert_eq!(
        watch.next().await.context("lag notification")??,
        WatchEvent::Resync
    );
    assert_eq!(store.list().await?.len(), 10);
    Ok(())
}

#[test]
fn condition_transition_time_changes_only_when_state_changes() {
    let initial = Condition {
        type_: "Ready".into(),
        status: ConditionStatus::False,
        reason: None,
        message: None,
        observed_generation: Some(1),
        last_transition_time: Utc::now(),
    };
    let mut status = Status::<()>::default();
    status.set_condition(initial.clone());
    let later = initial.last_transition_time + chrono::TimeDelta::seconds(2);
    status.set_condition(Condition {
        reason: Some("StillWaiting".into()),
        observed_generation: Some(2),
        last_transition_time: later,
        ..initial.clone()
    });
    assert_eq!(status.conditions.len(), 1);
    assert_eq!(
        status.conditions[0].last_transition_time,
        initial.last_transition_time
    );
    status.set_condition(Condition {
        status: ConditionStatus::True,
        last_transition_time: later,
        ..initial
    });
    assert_eq!(status.conditions[0].last_transition_time, later);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_reopen_cross_connection_conflicts_watches_and_history() -> anyhow::Result<()> {
    use setpoint::SqliteStore;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let store = SqliteStore::<Counter>::open(&path).await?;
    let original = store.create(Counter(9), None).await?;
    let uid = original.metadata.uid;
    let scheduled = Schedule {
        uid,
        revision: 1,
        due_at: Utc::now() + chrono::TimeDelta::hours(1),
        failures: 3,
    };
    store.save_schedule("controller", scheduled.clone()).await?;
    let event = Event::new(original.reference(), "test", "Started", "restart history");
    store.emit(event.clone()).await?;
    drop(store);
    let reopened = SqliteStore::<Counter>::open(&path).await?;
    assert_eq!(reopened.get(uid).await?, Some(original));
    assert_eq!(reopened.schedules("controller").await?, vec![scheduled]);
    assert_eq!(reopened.events(Some(uid)).await?, vec![event]);
    let other = SqliteStore::<Counter>::open(&path).await?;
    let mut watch = reopened.watch().await?;
    watch.next().await.context("initial resync")??;
    let (a, b) = tokio::join!(
        reopened.mutate(uid, 1, Mutation::Spec(Counter(10))),
        other.mutate(uid, 1, Mutation::Spec(Counter(11)))
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    // Drain any local notification, then require a notification from a separate connection.
    let mut watch = reopened.watch().await?;
    watch.next().await.context("initial resync")??;
    other.create(Counter(12), None).await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await?
            .context("external notification")??,
        WatchEvent::Resync
    );
    assert_eq!(reopened.list().await?.len(), 2);
    Ok(())
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_rejects_unknown_schema_and_surfaces_corruption() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let store = setpoint::SqliteStore::<Counter>::open(&path).await?;
    let resource = store.create(Counter(1), None).await?;
    let worker_path = path.clone();
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let connection = rusqlite::Connection::open(worker_path)?;
        // Bypass the derived JSON expression index to inject actual malformed storage.
        connection.execute_batch("DROP INDEX resources_watch_revision;")?;
        connection.execute("UPDATE resources SET body = '{invalid json'", [])?;
        Ok(())
    })
    .await??;
    assert!(matches!(
        store.get(resource.metadata.uid).await,
        Err(StoreError::Serialization(_))
    ));
    drop(store);
    let worker_path = path.clone();
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        rusqlite::Connection::open(worker_path)?.execute_batch("PRAGMA user_version = 99;")?;
        Ok(())
    })
    .await??;
    assert!(matches!(
        setpoint::SqliteStore::<Counter>::open(path).await,
        Err(StoreError::Invalid(_))
    ));
    Ok(())
}
