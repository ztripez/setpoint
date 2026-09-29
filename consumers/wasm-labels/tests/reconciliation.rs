//! Native and compiled guest components must preserve Setpoint resource semantics.
#[path = "../../../extensions/wasm/tests/support/mod.rs"]
mod support;

use anyhow::Context;
use setpoint::{
    Action, CancellationToken, Controller, MemoryStore, Mutation, Reconciler, Resource, ResourceId,
    Runtime, SqliteStore, Store, StoreError,
};
use setpoint_wasm::Host;
use setpoint_wasm_labels::{Error, LabelController, LabelRequest, LabelStatus};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

fn built_component(name: &str) -> anyhow::Result<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target =
        std::env::var_os("CARGO_TARGET_DIR").map_or_else(|| root.join("target"), PathBuf::from);
    let path = target.join("wasm-components").join(format!("{name}.wasm"));
    anyhow::ensure!(
        path.is_file(),
        "missing {}: run scripts/build-wasm-components.sh first",
        path.display()
    );
    Ok(path)
}

async fn request(component: PathBuf) -> anyhow::Result<LabelRequest> {
    Ok(LabelRequest {
        sha256: Host::digest(&component).await?,
        component,
        tags: BTreeMap::from([
            ("artist".into(), "Massive Attack".into()),
            ("title".into(), "Teardrop".into()),
        ]),
    })
}

async fn current(
    store: &dyn Store<LabelRequest>,
    uid: ResourceId,
) -> anyhow::Result<Resource<LabelRequest>> {
    store.get(uid).await?.context("request missing")
}

async fn ready(
    store: &dyn Store<LabelRequest>,
    uid: ResourceId,
    label: &str,
) -> anyhow::Result<Resource<LabelRequest>> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let resource = current(store, uid).await?;
            if resource.status.observed_generation == resource.metadata.generation
                && matches!(&resource.status.data, LabelStatus::Ready { label: actual, .. } if actual == label) {
                return Ok(resource);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await?
}

async fn start(
    store: Arc<dyn Store<LabelRequest>>,
) -> anyhow::Result<(
    CancellationToken,
    tokio::task::JoinHandle<Result<(), setpoint::RuntimeError>>,
)> {
    let mut runtime = Runtime::new();
    runtime.register(Controller::new(
        "wasm-labels",
        store,
        LabelController::new(Host::new().await?),
    ))?;
    let stop = CancellationToken::new();
    let running = tokio::spawn(runtime.run(stop.clone()));
    Ok((stop, running))
}

#[tokio::test]
async fn compiled_guest_replacement_and_sqlite_restart() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let database = directory.path().join("state.sqlite");
    let store = Arc::new(SqliteStore::<LabelRequest>::open(&database).await?);
    let created = store
        .create(request(built_component("artist-first")?).await?, None)
        .await?;
    let (stop, running) = start(store.clone()).await?;
    let first = ready(
        store.as_ref(),
        created.metadata.uid,
        "Massive Attack — Teardrop",
    )
    .await?;
    let replacement = request(built_component("title-first")?).await?;
    assert_ne!(replacement.sha256, first.spec.sha256);
    store
        .mutate(
            created.metadata.uid,
            first.metadata.revision,
            Mutation::Spec(replacement),
        )
        .await?;
    let replaced = ready(
        store.as_ref(),
        created.metadata.uid,
        "Teardrop — Massive Attack",
    )
    .await?;
    assert_eq!(replaced.metadata.generation, 2);
    assert!(
        matches!(&replaced.status.data, LabelStatus::Ready { sha256, .. } if sha256 == &replaced.spec.sha256)
    );
    stop.cancel();
    running.await??;
    drop(store);

    let store = Arc::new(SqliteStore::<LabelRequest>::open(&database).await?);
    let controller = LabelController::new(Host::new().await?);
    assert_eq!(
        controller
            .reconcile(
                current(store.as_ref(), created.metadata.uid).await?,
                store.clone()
            )
            .await?,
        Action::AwaitChange
    );
    assert_eq!(
        current(store.as_ref(), created.metadata.uid).await?,
        replaced
    );
    Ok(())
}

#[tokio::test]
async fn stale_success_and_failure_cannot_replace_new_intent_or_resurrect_deleted_requests()
-> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let good = support::component(directory.path(), "good", "", br#""old label""#, false)?;
    let bad = support::component(directory.path(), "bad", "unreachable", b"", false)?;
    let store = Arc::new(MemoryStore::<LabelRequest>::new()?);
    let controller = LabelController::new(Host::new().await?);
    for component in [good, bad] {
        let old = store.create(request(component).await?, None).await?;
        let mut spec = old.spec.clone();
        spec.tags.insert("title".into(), "new intent".into());
        let changed = store
            .mutate(
                old.metadata.uid,
                old.metadata.revision,
                Mutation::Spec(spec),
            )
            .await?
            .context("resource")?;
        assert!(matches!(
            controller.reconcile(old.clone(), store.clone()).await,
            Err(Error::Store(StoreError::Conflict { .. }))
        ));
        assert_eq!(current(store.as_ref(), old.metadata.uid).await?, changed);
        store
            .mutate(
                changed.metadata.uid,
                changed.metadata.revision,
                Mutation::Delete,
            )
            .await?;
        assert!(matches!(
            controller.reconcile(old.clone(), store.clone()).await,
            Err(Error::Store(StoreError::NotFound(_)))
        ));
        assert!(store.get(old.metadata.uid).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn invalid_output_and_guest_rejection_become_durable_failures() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let store =
        Arc::new(SqliteStore::<LabelRequest>::open(directory.path().join("state.sqlite")).await?);
    let controller = LabelController::new(Host::new().await?);
    let oversized = serde_json::to_vec(&"x".repeat(1025))?;
    for (name, output) in [
        ("oversized", oversized.as_slice()),
        ("json", b"not JSON".as_slice()),
        ("type", b"42"),
        ("empty", br#""   ""#),
        ("control", br#""a\nb""#),
    ] {
        let path = support::component(directory.path(), name, "", output, false)?;
        let resource = store.create(request(path).await?, None).await?;
        assert!(
            controller
                .reconcile(resource.clone(), store.clone())
                .await
                .is_err()
        );
        let failed = current(store.as_ref(), resource.metadata.uid).await?;
        assert!(matches!(failed.status.data, LabelStatus::Blocked { .. }));
        assert_eq!(failed.status.observed_generation, 0);
    }
    let mut spec = request(built_component("artist-first")?).await?;
    spec.tags.remove("title");
    let resource = store.create(spec, None).await?;
    assert!(matches!(
        controller.reconcile(resource.clone(), store.clone()).await,
        Err(Error::Wasm(setpoint_wasm::Error::Guest(_)))
    ));
    assert!(
        matches!(current(store.as_ref(), resource.metadata.uid).await?.status.data, LabelStatus::Blocked { message } if message.contains("missing title"))
    );
    Ok(())
}

#[tokio::test]
async fn loop_failure_obeys_backoff_and_recovers_after_restart() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let database = directory.path().join("state.sqlite");
    let path = support::component(
        directory.path(),
        "loop",
        "(loop $forever br $forever)",
        b"",
        false,
    )?;
    let store = Arc::new(SqliteStore::<LabelRequest>::open(&database).await?);
    let broken = store.create(request(path).await?, None).await?;
    let healthy_path = support::component(directory.path(), "healthy", "", br#""healthy""#, false)?;
    let healthy = store.create(request(healthy_path).await?, None).await?;
    let (stop, running) = start(store.clone()).await?;
    ready(store.as_ref(), healthy.metadata.uid, "healthy").await?;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if store
                .schedules("wasm-labels")
                .await?
                .iter()
                .any(|schedule| schedule.uid == broken.metadata.uid && schedule.failures > 0)
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    let failed = current(store.as_ref(), broken.metadata.uid).await?;
    assert!(
        matches!(&failed.status.data, LabelStatus::Blocked { message } if message.contains("fuel"))
    );
    let schedules = store.schedules("wasm-labels").await?;
    let schedule = schedules
        .iter()
        .find(|schedule| schedule.uid == broken.metadata.uid)
        .context("retry schedule")?;
    assert_eq!(schedule.failures, 1);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(current(store.as_ref(), broken.metadata.uid).await?, failed);
    stop.cancel();
    running.await??;
    drop(store);

    let store = Arc::new(SqliteStore::<LabelRequest>::open(&database).await?);
    assert_eq!(current(store.as_ref(), broken.metadata.uid).await?, failed);
    assert_eq!(store.schedules("wasm-labels").await?, schedules);
    store
        .mutate(
            failed.metadata.uid,
            failed.metadata.revision,
            Mutation::Spec(request(built_component("title-first")?).await?),
        )
        .await?;
    let (stop, running) = start(store.clone()).await?;
    ready(
        store.as_ref(),
        broken.metadata.uid,
        "Teardrop — Massive Attack",
    )
    .await?;
    stop.cancel();
    running.await??;
    Ok(())
}
