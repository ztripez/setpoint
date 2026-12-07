use super::*;
use anyhow::Context;
use setpoint::{ResourceId, ResourceRef, SqliteStore};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct Adapter {
    kind: &'static str,
    finalizer: &'static str,
    acquisitions: AtomicUsize,
    hold: AtomicBool,
    fail: AtomicBool,
}
impl Adapter {
    fn new(kind: &'static str, finalizer: &'static str) -> Arc<Self> {
        Arc::new(Self {
            kind,
            finalizer,
            acquisitions: AtomicUsize::new(0),
            hold: AtomicBool::new(false),
            fail: AtomicBool::new(false),
        })
    }
}
#[async_trait]
impl AcquisitionAdapter for Adapter {
    fn source_kind(&self) -> &'static str {
        self.kind
    }
    fn finalizer(&self) -> &'static str {
        self.finalizer
    }
    async fn acquire(
        &self,
        request: &Resource<Acquisition>,
    ) -> Result<(AcquisitionStatus, Action), StoreError> {
        assert!(request.metadata.finalizers.contains(self.finalizer));
        assert_eq!(request.spec.source.kind, self.kind);
        self.acquisitions.fetch_add(1, Ordering::SeqCst);
        Ok((
            AcquisitionStatus::Ready {
                artifact: reference("arr/Artifact.v1alpha1"),
            },
            Action::AwaitChange,
        ))
    }
    async fn release(&self, request: &Resource<Acquisition>) -> Result<Release, StoreError> {
        assert!(request.metadata.finalizers.contains(self.finalizer));
        if self.fail.load(Ordering::SeqCst) {
            return Err(StoreError::Invalid("cleanup unavailable".into()));
        }
        Ok(if self.hold.load(Ordering::SeqCst) {
            Release::Pending(Action::AwaitChange)
        } else {
            Release::Complete
        })
    }
}
fn reference(kind: &str) -> ResourceRef {
    ResourceRef {
        kind: kind.into(),
        uid: ResourceId::new_v4(),
    }
}
async fn request(
    store: &dyn Store<Acquisition>,
    kind: &str,
) -> anyhow::Result<Resource<Acquisition>> {
    Ok(store
        .create(
            Acquisition {
                consumer: reference("test/Consumer"),
                consumer_generation: 1,
                source: reference(kind),
            },
            None,
        )
        .await?)
}
async fn step(
    controller: &AcquisitionController,
    store: &Arc<SqliteStore<Acquisition>>,
    uid: ResourceId,
) -> anyhow::Result<()> {
    controller
        .reconcile(store.get(uid).await?.context("request")?, store.clone())
        .await?;
    Ok(())
}

#[tokio::test]
async fn switching_provider_waits_for_recorded_cleanup_even_after_reopening() -> anyhow::Result<()>
{
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("requests.sqlite");
    let mut store = Arc::new(SqliteStore::<Acquisition>::open(&db).await?);
    let first = Adapter::new("test/First", "test/first-work");
    let second = Adapter::new("test/Second", "test/second-work");
    let controller =
        AcquisitionController::new([first.clone() as Arc<dyn AcquisitionAdapter>, second.clone()])?;
    let original = request(store.as_ref(), first.kind).await?;
    let uid = original.metadata.uid;
    step(&controller, &store, uid).await?;
    assert_eq!(first.acquisitions.load(Ordering::SeqCst), 0);
    step(&controller, &store, uid).await?;
    assert_eq!(first.acquisitions.load(Ordering::SeqCst), 1);
    let mut edited = store.get(uid).await?.context("request")?;
    edited.spec.source = reference(second.kind);
    store
        .mutate(uid, edited.metadata.revision, Mutation::Spec(edited.spec))
        .await?;
    first.hold.store(true, Ordering::SeqCst);
    step(&controller, &store, uid).await?;
    assert_eq!(second.acquisitions.load(Ordering::SeqCst), 0);
    assert!(matches!(
        store.get(uid).await?.context("request")?.status.data,
        AcquisitionStatus::Pending
    ));
    drop(store);
    store = Arc::new(SqliteStore::open(&db).await?);
    let disabled = AcquisitionController::new([second.clone() as Arc<dyn AcquisitionAdapter>])?;
    step(&disabled, &store, uid).await?;
    let blocked = store.get(uid).await?.context("request")?;
    assert!(blocked.metadata.finalizers.contains(first.finalizer));
    assert!(
        matches!(blocked.status.data, AcquisitionStatus::Blocked { message } if message.contains("unavailable provider"))
    );
    assert_eq!(second.acquisitions.load(Ordering::SeqCst), 0);
    first.fail.store(true, Ordering::SeqCst);
    assert!(step(&controller, &store, uid).await.is_err());
    assert!(
        store
            .get(uid)
            .await?
            .context("request")?
            .metadata
            .finalizers
            .contains(first.finalizer)
    );
    first.fail.store(false, Ordering::SeqCst);
    first.hold.store(false, Ordering::SeqCst);
    step(&controller, &store, uid).await?; // release previous provider
    step(&controller, &store, uid).await?; // record next provider's ownership
    assert_eq!(second.acquisitions.load(Ordering::SeqCst), 0);
    step(&controller, &store, uid).await?;
    assert_eq!(second.acquisitions.load(Ordering::SeqCst), 1);
    let ready = store.get(uid).await?.context("request")?;
    assert!(!ready.metadata.finalizers.contains(first.finalizer));
    assert!(ready.metadata.finalizers.contains(second.finalizer));
    store
        .mutate(uid, ready.metadata.revision, Mutation::Delete)
        .await?;
    second.hold.store(true, Ordering::SeqCst);
    step(&controller, &store, uid).await?;
    assert!(store.get(uid).await?.is_some());
    second.hold.store(false, Ordering::SeqCst);
    step(&controller, &store, uid).await?;
    assert!(store.get(uid).await?.is_none());
    assert_eq!(second.acquisitions.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn unsupported_source_is_blocked_without_claiming_cleanup_or_repeating_events()
-> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store =
        Arc::new(SqliteStore::<Acquisition>::open(dir.path().join("requests.sqlite")).await?);
    let controller =
        AcquisitionController::new([])?.with_event_source("arr::controllers::acquisition");
    let request = request(store.as_ref(), "test/Unavailable").await?;
    step(&controller, &store, request.metadata.uid).await?;
    let blocked = store.get(request.metadata.uid).await?.context("request")?;
    assert!(
        matches!(blocked.status.data, AcquisitionStatus::Unavailable { message } if message.contains("unsupported acquisition source"))
    );
    assert_eq!(blocked.metadata.finalizers.len(), 0);
    step(&controller, &store, request.metadata.uid).await?;
    assert_eq!(
        store
            .get(request.metadata.uid)
            .await?
            .context("request")?
            .metadata
            .revision,
        blocked.metadata.revision
    );
    let events = store.events(Some(request.metadata.uid)).await?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].source, "arr::controllers::acquisition");
    Ok(())
}

#[test]
fn duplicate_routes_and_cleanup_identities_are_rejected() {
    for (kind, finalizer) in [
        ("test/First", "test/other-work"),
        ("test/Second", "test/first-work"),
        ("", "test/other-work"),
        ("test/Second", ""),
    ] {
        assert!(
            AcquisitionController::new([
                Adapter::new("test/First", "test/first-work") as Arc<dyn AcquisitionAdapter>,
                Adapter::new(kind, finalizer),
            ])
            .is_err()
        );
    }
}
