//! Status and history must commit together, including after failure and reopening.
use anyhow::Context;
use futures::{FutureExt, StreamExt};
use serde::{Deserialize, Serialize};
use setpoint::{Event, MemoryStore, Mutation, ResourceId, ResourceSpec, Status, Store, StoreError};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Work;
impl ResourceSpec for Work {
    const KIND: &'static str = "test/AtomicWork";
    type Status = u32;
}

async fn contract(store: &dyn Store<Work>) -> anyhow::Result<ResourceId> {
    let mut watch = store.watch().await?;
    assert_eq!(
        watch.next().await.context("resync")??,
        setpoint::WatchEvent::Resync
    );
    let created = store.create(Work, None).await?;
    assert_eq!(
        watch.next().await.context("created")??,
        setpoint::WatchEvent::Added(created.reference())
    );
    let uid = created.metadata.uid;
    let status = Status {
        data: 7,
        observed_generation: 1,
        ..Status::default()
    };
    let event = Event::new(
        created.reference(),
        "test-controller",
        "Observed",
        "Seven observed",
    );
    let updated = store
        .mutate(
            uid,
            1,
            Mutation::StatusWithEvent {
                status: status.clone(),
                event: event.clone(),
            },
        )
        .await?
        .context("resource")?;
    assert_eq!(
        watch.next().await.context("modified")??,
        setpoint::WatchEvent::Modified(created.reference())
    );
    assert_eq!(updated.status, status);
    assert_eq!(updated.metadata.revision, 2);
    assert_eq!(updated.metadata.generation, 1);
    assert_eq!(store.events(Some(uid)).await?, vec![event.clone()]);

    rejected_mutations(store, &created, &status, &event).await?;
    assert!(watch.next().now_or_never().is_none());
    assert_eq!(store.get(uid).await?, Some(updated.clone()));
    assert_eq!(store.events(None).await?, vec![event]);

    // An unchanged status may accompany new history, without a resource revision.
    let note = Event::new(created.reference(), "test", "Changed", "new event");
    let unchanged = store
        .mutate(
            uid,
            2,
            Mutation::StatusWithEvent {
                status,
                event: note.clone(),
            },
        )
        .await?
        .context("resource")?;
    assert_eq!(unchanged, updated);
    assert!(watch.next().now_or_never().is_none());
    assert_eq!(store.events(Some(uid)).await?.last(), Some(&note));
    store.mutate(uid, 2, Mutation::Delete).await?;
    assert_eq!(store.events(Some(uid)).await?.len(), 2);
    Ok(uid)
}

#[expect(
    clippy::too_many_lines,
    reason = "Transactional rejection cases share one unchanged resource baseline"
)]
async fn rejected_mutations(
    store: &dyn Store<Work>,
    created: &setpoint::Resource<Work>,
    status: &Status<u32>,
    event: &Event,
) -> anyhow::Result<()> {
    let uid = created.metadata.uid;
    // The SQL backend has already attempted the status UPDATE when duplicate
    // event insertion fails. Neither that update nor a second event may survive.
    let changed = Status {
        data: 8,
        ..status.clone()
    };
    assert!(
        store
            .mutate(
                uid,
                2,
                Mutation::StatusWithEvent {
                    status: changed.clone(),
                    event: event.clone()
                }
            )
            .await
            .is_err()
    );
    let mut invalid = event.clone();
    invalid.uid = ResourceId::new_v4();
    invalid.resource.uid = ResourceId::new_v4();
    assert!(
        store
            .mutate(
                uid,
                2,
                Mutation::StatusWithEvent {
                    status: changed.clone(),
                    event: invalid
                }
            )
            .await
            .is_err()
    );
    for (kind, source, reason) in [
        ("other-kind", "test", "Changed"),
        (Work::KIND, "", "Changed"),
        (Work::KIND, "test", ""),
    ] {
        let mut invalid = Event::new(created.reference(), source, reason, "invalid");
        invalid.resource.kind = kind.into();
        assert!(
            store
                .mutate(
                    uid,
                    2,
                    Mutation::StatusWithEvent {
                        status: changed.clone(),
                        event: invalid
                    }
                )
                .await
                .is_err()
        );
    }
    let fresh = || Event::new(created.reference(), "test", "Changed", "new event");
    assert!(matches!(
        store
            .mutate(
                uid,
                1,
                Mutation::StatusWithEvent {
                    status: changed,
                    event: fresh()
                }
            )
            .await,
        Err(StoreError::Conflict { .. })
    ));
    assert!(
        store
            .mutate(
                uid,
                2,
                Mutation::StatusWithEvent {
                    status: Status {
                        observed_generation: 2,
                        ..status.clone()
                    },
                    event: fresh()
                }
            )
            .await
            .is_err()
    );
    assert!(matches!(
        store
            .mutate(
                ResourceId::new_v4(),
                1,
                Mutation::StatusWithEvent {
                    status: status.clone(),
                    event: fresh()
                }
            )
            .await,
        Err(StoreError::NotFound(_))
    ));
    Ok(())
}

#[tokio::test]
async fn memory_status_and_event_are_atomic() -> anyhow::Result<()> {
    contract(&MemoryStore::new()?).await?;
    Ok(())
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_status_and_event_are_atomic_and_history_survives_reopening() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("state.sqlite");
    let store = setpoint::SqliteStore::open(&path).await?;
    let uid = contract(&store).await?;
    let events = store.events(Some(uid)).await?;
    drop(store);
    let reopened = setpoint::SqliteStore::<Work>::open(path).await?;
    assert!(reopened.get(uid).await?.is_none());
    assert_eq!(reopened.events(Some(uid)).await?, events);
    Ok(())
}
