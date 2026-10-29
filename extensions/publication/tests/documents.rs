//! A plain-text installer using its own SQLite journal and explicit policy callbacks.
use anyhow::Context;
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, ConditionStatus, Mutation, Reconciler, Resource, ResourceId, ResourceSpec, SqliteStore,
    Store, StoreError, async_trait,
};
use setpoint_filesystem::{FileSource, FileStamp, copying, transfer};
use setpoint_publication::{Adapter, Approval, Paths, Phase, PublicationController};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::fs;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transfer(#[from] transfer::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Invalid(String),
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Document {
    source: PathBuf,
    destination: PathBuf,
}
impl ResourceSpec for Document {
    const KIND: &'static str = "example/DocumentInstall";
    type Status = Status;
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
enum Stop {
    #[default]
    None,
    Requested,
    Cancelled,
    Committed,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Status {
    work: Option<Work>,
    stop: Stop,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Work {
    spec: Document,
    generation: u64,
    source: FileSource,
    phase: Journal,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum Journal {
    Copying(u64),
    Publishing { output: FileStamp, sha256: String },
    Ready { output: FileStamp, sha256: String },
}
#[derive(Default)]
struct Installer {
    allowed: AtomicBool,
    lose_ready_checkpoint: AtomicBool,
    deny_cleanup: AtomicBool,
    edit_during_commit: AtomicBool,
}
fn partial(work: &Work, uid: ResourceId) -> PathBuf {
    work.spec
        .destination
        .with_file_name(format!(".install-{uid}.partial"))
}
#[async_trait]
impl Adapter<Document> for Arc<Installer> {
    type Work = Work;
    type Error = Error;
    fn invalid(message: &str) -> Error {
        Error::Invalid(message.into())
    }
    fn work(resource: &Resource<Document>) -> Option<&Work> {
        resource.status.data.work.as_ref()
    }
    fn phase(work: &Work) -> Result<Phase, Error> {
        Ok(match &work.phase {
            Journal::Copying(_) => Phase::Staging,
            Journal::Publishing { output, sha256 } => Phase::Publishing {
                output: output.clone(),
                sha256: sha256.clone(),
            },
            Journal::Ready { output, .. } => Phase::Ready {
                output: output.clone(),
            },
        })
    }
    fn paths(work: &Work, uid: ResourceId) -> Result<Paths, Error> {
        Ok(Paths {
            source: work.source.clone(),
            staging: partial(work, uid),
            destination: work.spec.destination.clone(),
        })
    }
    fn committed(work: &mut Work, output: FileStamp, sha256: String) {
        work.phase = Journal::Ready { output, sha256 };
    }
    fn cancelled(resource: &Resource<Document>) -> bool {
        resource.status.data.stop == Stop::Cancelled
    }
    fn validate_intent(resource: &Resource<Document>, work: &Work) -> Result<(), Error> {
        if resource.spec != work.spec || resource.metadata.generation != work.generation {
            return Err(Self::invalid("intent is frozen"));
        }
        Ok(())
    }
    async fn prepare(
        &self,
        resource: &mut Resource<Document>,
        store: &dyn Store<Document>,
    ) -> Result<Action, Error> {
        if !self.allowed.load(Ordering::SeqCst) {
            return Err(Self::invalid("permission denied"));
        }
        let work = Work {
            spec: resource.spec.clone(),
            generation: resource.metadata.generation,
            source: FileSource {
                path: resource.spec.source.clone(),
                stamp: transfer::file_stamp(&resource.spec.source).await?,
            },
            phase: Journal::Copying(0),
        };
        self.parents(&work).await?;
        if work.spec.source == work.spec.destination
            || transfer::exists(&work.spec.destination).await?
            || transfer::exists(&partial(&work, resource.metadata.uid)).await?
        {
            return Err(Self::invalid("destination or staging is occupied"));
        }
        self.checkpoint(resource, store, work).await?;
        Ok(Action::RequeueNow)
    }
    async fn authorize(
        &self,
        resource: &Resource<Document>,
        _work: &Work,
        store: &dyn Store<Document>,
    ) -> Result<Approval<Work>, Error> {
        if !self.allowed.load(Ordering::SeqCst) {
            return Err(Self::invalid("permission denied"));
        }
        let current = store.get(resource.metadata.uid).await?;
        Ok(
            if current.is_some_and(|r| {
                r.metadata.revision == resource.metadata.revision
                    && r.metadata.deletion_timestamp.is_none()
            }) {
                Approval::Proceed
            } else {
                Approval::Requeue
            },
        )
    }
    async fn stage(&self, resource: &Resource<Document>, work: &mut Work) -> Result<(), Error> {
        let Journal::Copying(copied) = work.phase else {
            return Err(Self::invalid("not copying"));
        };
        work.phase =
            match copying::step(&work.source, &partial(work, resource.metadata.uid), copied).await?
            {
                copying::Progress::Copying { copied_bytes } => Journal::Copying(copied_bytes),
                copying::Progress::Complete { output, sha256 } => {
                    Journal::Publishing { output, sha256 }
                }
            };
        Ok(())
    }
    async fn authorize_commit(
        &self,
        resource: &Resource<Document>,
        _work: &Work,
        store: &dyn Store<Document>,
    ) -> Result<bool, Error> {
        if self.edit_during_commit.swap(false, Ordering::SeqCst) {
            let mut status = resource.status.clone();
            status.data.stop = Stop::Requested;
            store
                .mutate(
                    resource.metadata.uid,
                    resource.metadata.revision,
                    Mutation::Status(status),
                )
                .await?;
        }
        Ok(self.allowed.load(Ordering::SeqCst))
    }
    async fn parents(&self, work: &Work) -> Result<(), Error> {
        let parent = work
            .spec
            .destination
            .parent()
            .ok_or_else(|| Self::invalid("missing parent"))?;
        if !parent.is_absolute() || !fs::symlink_metadata(parent).await?.is_dir() {
            return Err(Self::invalid("untrusted parent"));
        }
        Ok(())
    }
    async fn cleanup(&self, work: &Work, uid: ResourceId) -> Result<(), Error> {
        if self.deny_cleanup.load(Ordering::SeqCst) {
            return Err(Self::invalid("cleanup authority denied"));
        }
        self.parents(work).await?;
        let staging = partial(work, uid);
        if transfer::exists(&staging).await? {
            transfer::file_stamp(&staging).await?;
            if matches!(work.phase, Journal::Ready { .. })
                && !transfer::same_file(&staging, &work.spec.destination).await?
            {
                return Err(Self::invalid(
                    "staging no longer identifies published output",
                ));
            }
            fs::remove_file(staging).await?;
        }
        Ok(())
    }
    async fn settle(
        &self,
        resource: &mut Resource<Document>,
        store: &dyn Store<Document>,
    ) -> Result<bool, Error> {
        if resource.status.data.stop != Stop::Requested {
            return Ok(false);
        }
        let committed = resource
            .status
            .data
            .work
            .as_ref()
            .is_some_and(|w| matches!(w.phase, Journal::Ready { .. }));
        if let Some(work) = &resource.status.data.work {
            self.cleanup(work, resource.metadata.uid).await?;
        }
        let mut status = resource.status.data.clone();
        status.stop = if committed {
            Stop::Committed
        } else {
            Stop::Cancelled
        };
        setpoint_content::status::save(
            resource,
            store,
            "documents/installer",
            status,
            ConditionStatus::False,
            "CancellationSettled",
            None,
        )
        .await?;
        Ok(!committed)
    }
    async fn ready(&self, _resource: &mut Resource<Document>, _work: &Work) -> Result<(), Error> {
        Ok(())
    }
    async fn checkpoint(
        &self,
        resource: &mut Resource<Document>,
        store: &dyn Store<Document>,
        work: Work,
    ) -> Result<(), Error> {
        let ready = matches!(work.phase, Journal::Ready { .. });
        if ready && self.lose_ready_checkpoint.swap(false, Ordering::SeqCst) {
            return Err(Self::invalid("simulated lost ready checkpoint"));
        }
        let status = Status {
            work: Some(work),
            stop: resource.status.data.stop.clone(),
        };
        setpoint_content::status::save(
            resource,
            store,
            "documents/installer",
            status,
            if ready {
                ConditionStatus::True
            } else {
                ConditionStatus::False
            },
            "DocumentInstall",
            None,
        )
        .await?;
        Ok(())
    }
}
struct Fixture {
    _dir: tempfile::TempDir,
    database: PathBuf,
    store: Arc<SqliteStore<Document>>,
    uid: ResourceId,
    host: Arc<Installer>,
    controller: PublicationController<Arc<Installer>>,
}
impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("input.txt");
        let destination = dir.path().join("output.txt");
        fs::write(&source, b"plain text document").await?;
        let database = dir.path().join("state.sqlite");
        let store = Arc::new(SqliteStore::open(&database).await?);
        let resource = store
            .create(
                Document {
                    source,
                    destination,
                },
                None,
            )
            .await?;
        let host = Arc::new(Installer::default());
        host.allowed.store(true, Ordering::SeqCst);
        let controller = PublicationController {
            adapter: host.clone(),
            finalizer: "documents/staging",
            poll: Duration::from_secs(2),
        };
        Ok(Self {
            _dir: dir,
            database,
            store,
            uid: resource.metadata.uid,
            host,
            controller,
        })
    }
    async fn read(&self) -> anyhow::Result<Resource<Document>> {
        self.store.get(self.uid).await?.context("document")
    }
    async fn tick(&self) -> Result<Action, Error> {
        let resource = self
            .store
            .get(self.uid)
            .await?
            .ok_or_else(|| Error::Invalid("missing".into()))?;
        self.controller
            .reconcile(resource, self.store.clone())
            .await
    }
    async fn staged(&self) -> anyhow::Result<Resource<Document>> {
        self.tick().await?;
        let finalized = self.read().await?;
        assert!(finalized.metadata.finalizers.contains("documents/staging"));
        assert!(finalized.status.data.work.is_none());
        self.tick().await?;
        self.tick().await?;
        let staged = self.read().await?;
        assert!(matches!(
            staged.status.data.work.as_ref().map(|w| &w.phase),
            Some(Journal::Publishing { .. })
        ));
        assert!(!staged.spec.destination.exists());
        Ok(staged)
    }
}

#[tokio::test]
async fn lost_commit_recovers_before_revoked_permission_and_source_loss_then_retains_output()
-> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let staged = f.staged().await?;
    f.host.lose_ready_checkpoint.store(true, Ordering::SeqCst);
    assert!(f.tick().await.is_err());
    assert_eq!(f.read().await?, staged);
    assert_eq!(
        fs::read(&staged.spec.destination).await?,
        b"plain text document"
    );
    f.host.allowed.store(false, Ordering::SeqCst);
    fs::remove_file(&staged.spec.source).await?;
    f.store = Arc::new(SqliteStore::open(&f.database).await?);
    f.tick().await?;
    let ready = f.read().await?;
    assert!(matches!(
        ready.status.data.work.as_ref().map(|w| &w.phase),
        Some(Journal::Ready { .. })
    ));
    f.store
        .mutate(f.uid, ready.metadata.revision, Mutation::Delete)
        .await?;
    f.tick().await?;
    assert!(f.store.get(f.uid).await?.is_none());
    assert_eq!(
        fs::read(&ready.spec.destination).await?,
        b"plain text document"
    );
    Ok(())
}

#[tokio::test]
async fn denial_and_cancellation_stop_before_commit_and_cleanup_failure_retains_finalizer()
-> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let staged = f.staged().await?;
    f.host.allowed.store(false, Ordering::SeqCst);
    assert!(f.tick().await.is_err());
    assert!(!staged.spec.destination.exists());
    let mut status = staged.status.clone();
    status.data.stop = Stop::Requested;
    let stopping = f
        .store
        .mutate(f.uid, staged.metadata.revision, Mutation::Status(status))
        .await?
        .context("stop")?;
    f.host.deny_cleanup.store(true, Ordering::SeqCst);
    assert!(f.tick().await.is_err());
    assert_eq!(f.read().await?, stopping);
    f.host.deny_cleanup.store(false, Ordering::SeqCst);
    f.tick().await?;
    assert_eq!(f.read().await?.status.data.stop, Stop::Cancelled);
    assert!(!staged.spec.destination.exists());
    let current = f.read().await?;
    f.store
        .mutate(f.uid, current.metadata.revision, Mutation::Delete)
        .await?;
    f.host.deny_cleanup.store(true, Ordering::SeqCst);
    assert!(f.tick().await.is_err());
    assert!(
        f.read()
            .await?
            .metadata
            .finalizers
            .contains("documents/staging")
    );
    f.host.deny_cleanup.store(false, Ordering::SeqCst);
    f.tick().await?;
    assert!(f.store.get(f.uid).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn a_status_change_during_authorization_prevents_commit() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let staged = f.staged().await?;
    f.host.edit_during_commit.store(true, Ordering::SeqCst);
    assert_eq!(f.tick().await?, Action::RequeueNow);
    assert!(!staged.spec.destination.exists());
    f.tick().await?;
    assert_eq!(f.read().await?.status.data.stop, Stop::Cancelled);
    Ok(())
}

#[tokio::test]
async fn foreign_destination_and_modified_staging_are_never_adopted() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let staged = f.staged().await?;
    fs::write(&staged.spec.destination, b"plain text document").await?;
    assert!(f.tick().await.is_err());
    assert_eq!(
        fs::read(&staged.spec.destination).await?,
        b"plain text document"
    );
    fs::remove_file(&staged.spec.destination).await?;
    let work = staged.status.data.work.as_ref().context("journal")?;
    fs::write(partial(work, f.uid), b"corrupt staged bytes").await?;
    assert!(f.tick().await.is_err());
    assert!(!staged.spec.destination.exists());
    assert_eq!(f.read().await?, staged);
    Ok(())
}

#[tokio::test]
async fn deletion_recovers_a_committed_link_before_releasing_staging_ownership()
-> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let staged = f.staged().await?;
    f.host.lose_ready_checkpoint.store(true, Ordering::SeqCst);
    assert!(f.tick().await.is_err());
    f.store
        .mutate(f.uid, staged.metadata.revision, Mutation::Delete)
        .await?;
    f.host.allowed.store(false, Ordering::SeqCst);
    f.store = Arc::new(SqliteStore::open(&f.database).await?);
    f.tick().await?;
    assert!(f.store.get(f.uid).await?.is_none());
    assert_eq!(
        fs::read(&staged.spec.destination).await?,
        b"plain text document"
    );
    assert!(!partial(staged.status.data.work.as_ref().context("journal")?, f.uid).exists());
    Ok(())
}

#[tokio::test]
async fn frozen_intent_and_changed_ready_output_cannot_restart_publication() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let staged = f.staged().await?;
    let mut edited = staged.spec.clone();
    edited.destination = edited.destination.with_file_name("different.txt");
    f.store
        .mutate(
            f.uid,
            staged.metadata.revision,
            Mutation::Spec(edited.clone()),
        )
        .await?;
    assert!(f.tick().await.is_err());
    assert!(!edited.destination.exists());
    assert!(!staged.spec.destination.exists());

    let f = Fixture::new().await?;
    let staged = f.staged().await?;
    f.tick().await?;
    fs::write(&staged.spec.destination, b"external modification").await?;
    assert!(f.tick().await.is_err());
    assert_eq!(
        fs::read(&staged.spec.destination).await?,
        b"external modification"
    );
    Ok(())
}
