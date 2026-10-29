use super::save;
use anyhow::Context;
use serde::{Deserialize, Serialize};
use setpoint::{ConditionStatus, EventLevel, Mutation, ResourceSpec, Store, StoreError};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Work(u32);
impl ResourceSpec for Work {
    const KIND: &'static str = "test/Observation";
    type Status = u32;
}

#[tokio::test]
async fn transitions_are_durable_without_checkpoint_or_retry_spam() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("state.sqlite");
    let store = setpoint::SqliteStore::<Work>::open(&path).await?;
    let mut work = store
        .create(Work(1), Some("Preserved label".into()))
        .await?;
    save(
        &mut work,
        &store,
        "test-controller",
        1,
        ConditionStatus::False,
        "Working",
        None,
    )
    .await?;
    save(
        &mut work,
        &store,
        "test-controller",
        2,
        ConditionStatus::False,
        "Working",
        None,
    )
    .await?;
    assert_eq!(store.events(None).await?.len(), 1);
    save(
        &mut work,
        &store,
        "test-controller",
        2,
        ConditionStatus::False,
        "Unavailable",
        Some("input missing".into()),
    )
    .await?;
    save(
        &mut work,
        &store,
        "test-controller",
        2,
        ConditionStatus::False,
        "Unavailable",
        Some("input missing".into()),
    )
    .await?;
    assert_eq!(store.events(None).await?.len(), 2);
    let mut stale = work.clone();
    save(
        &mut work,
        &store,
        "test-controller",
        3,
        ConditionStatus::True,
        "Available",
        None,
    )
    .await?;
    let recovered = store.events(None).await?;
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[1].level, EventLevel::Warning);
    assert_eq!(recovered[1].message, "input missing");
    assert_eq!(recovered[2].level, EventLevel::Normal);
    assert_eq!(
        recovered[2].data.as_ref().context("data")?["resource_revision"],
        work.metadata.revision
    );
    assert_eq!(
        recovered[2].data.as_ref().context("data")?["name"],
        "Preserved label"
    );
    assert!(matches!(
        save(
            &mut stale,
            &store,
            "stale-controller",
            9,
            ConditionStatus::False,
            "Stale",
            None
        )
        .await,
        Err(StoreError::Conflict { .. })
    ));
    assert_eq!(store.events(None).await?, recovered);
    let uid = work.metadata.uid;
    drop(store);
    reopened_history(&path, uid, recovered).await
}

async fn reopened_history(
    path: &std::path::Path,
    uid: setpoint::ResourceId,
    recovered: Vec<setpoint::Event>,
) -> anyhow::Result<()> {
    let store = setpoint::SqliteStore::<Work>::open(path).await?;
    let mut work = store.get(uid).await?.context("reopened")?;
    save(
        &mut work,
        &store,
        "test-controller",
        3,
        ConditionStatus::True,
        "Available",
        None,
    )
    .await?;
    assert_eq!(store.events(None).await?, recovered);
    work = store
        .mutate(uid, work.metadata.revision, Mutation::Spec(Work(2)))
        .await?
        .context("updated")?;
    save(
        &mut work,
        &store,
        "test-controller",
        3,
        ConditionStatus::True,
        "Available",
        None,
    )
    .await?;
    assert_eq!(store.events(None).await?.len(), 4);
    store
        .mutate(uid, work.metadata.revision, Mutation::Delete)
        .await?;
    assert_eq!(store.events(Some(uid)).await?.len(), 4);
    Ok(())
}
