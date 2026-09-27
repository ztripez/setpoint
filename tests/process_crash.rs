//! Abrupt process termination at finalizer, external-write, and cleanup boundaries.
#![cfg(feature = "sqlite")]

use std::{
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, mpsc},
    time::Duration,
};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, CancellationToken, Controller, Mutation, Reconciler, Resource, ResourceId,
    ResourceSpec, Runtime, SqliteStore, Store, StoreError, async_trait,
};

const FINALIZER: &str = "crash-test/file";
const MARKER: &str = "SETPOINT_CRASH_BOUNDARY";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct File {
    path: PathBuf,
    contents: String,
}

impl ResourceSpec for File {
    const KIND: &'static str = "CrashTestFile";
    type Status = ();
}

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

struct FileController {
    crash_at: String,
    shutdown: CancellationToken,
}

impl FileController {
    async fn boundary(&self, stage: &str) -> Result<(), Error> {
        if self.crash_at == stage {
            println!("{MARKER}");
            std::io::stdout().flush()?;
            // The parent kills this process while a real runtime reconciliation
            // is pending. No graceful shutdown or destructor can commit progress.
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

#[async_trait]
impl Reconciler<File> for FileController {
    type Error = Error;

    async fn reconcile(
        &self,
        mut resource: Resource<File>,
        store: Arc<dyn Store<File>>,
    ) -> Result<Action, Error> {
        let uid = resource.metadata.uid;
        let revision = resource.metadata.revision;
        if resource.metadata.deletion_timestamp.is_some() {
            match tokio::fs::remove_file(&resource.spec.path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            self.boundary("cleanup").await?;
            store
                .mutate(uid, revision, Mutation::RemoveFinalizer(FINALIZER.into()))
                .await?;
            self.shutdown.cancel();
            return Ok(Action::AwaitChange);
        }
        if !resource.metadata.finalizers.contains(FINALIZER) {
            store
                .mutate(uid, revision, Mutation::AddFinalizer(FINALIZER.into()))
                .await?;
            self.boundary("finalizer").await?;
            return Ok(Action::RequeueNow);
        }
        tokio::fs::write(&resource.spec.path, &resource.spec.contents).await?;
        self.boundary("apply").await?;
        resource.status.observed_generation = resource.metadata.generation;
        store
            .mutate(uid, revision, Mutation::Status(resource.status))
            .await?;
        self.shutdown.cancel();
        Ok(Action::AwaitChange)
    }
}

#[test]
fn crash_worker() -> anyhow::Result<()> {
    let Some(database) = std::env::var_os("SETPOINT_CRASH_DATABASE") else {
        return Ok(());
    };
    let crash_at = std::env::var("SETPOINT_CRASH_STAGE")?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let store = Arc::new(SqliteStore::<File>::open(database).await?);
        let shutdown = CancellationToken::new();
        let mut runtime = Runtime::new();
        runtime.register(Controller::new(
            "file",
            store,
            FileController {
                crash_at,
                shutdown: shutdown.clone(),
            },
        ))?;
        runtime.run(shutdown).await?;
        Ok(())
    })
}

fn command(database: &Path, stage: &str) -> anyhow::Result<Command> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["--exact", "crash_worker", "--nocapture"])
        .env("SETPOINT_CRASH_DATABASE", database)
        .env("SETPOINT_CRASH_STAGE", stage);
    Ok(command)
}

fn kill_at(database: &Path, stage: &str) -> anyhow::Result<()> {
    let mut child = command(database, stage)?
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let output = child.stdout.take().context("child stdout")?;
    let (send, receive) = mpsc::channel();
    let reader = std::thread::spawn(move || -> anyhow::Result<()> {
        for line in BufReader::new(output).lines() {
            if line? == MARKER {
                send.send(()).context("parent stopped waiting")?;
                break;
            }
        }
        Ok(())
    });
    let boundary = receive.recv_timeout(Duration::from_secs(10));
    child.kill()?;
    let status = child.wait()?;
    reader
        .join()
        .map_err(|_| anyhow::anyhow!("child output reader panicked"))??;
    boundary.context("child never reached crash boundary")?;
    assert!(!status.success());
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9));
    }
    Ok(())
}

fn finish(database: &Path) -> anyhow::Result<()> {
    let mut child = command(database, "finish")?
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while child.try_wait()?.is_none() {
        if std::time::Instant::now() >= deadline {
            child.kill()?;
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output()?;
    anyhow::ensure!(
        output.status.success(),
        "recovery worker failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

async fn snapshot(database: &Path, uid: ResourceId) -> anyhow::Result<Resource<File>> {
    SqliteStore::<File>::open(database)
        .await?
        .get(uid)
        .await?
        .context("resource missing")
}

#[test]
fn killed_reconciliations_recover_latest_intent_and_complete_cleanup() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let database = dir.path().join("state.sqlite");
    let destination = dir.path().join("output");
    let runtime = tokio::runtime::Runtime::new()?;
    let initial = runtime.block_on(async {
        SqliteStore::<File>::open(&database)
            .await?
            .create(
                File {
                    path: destination.clone(),
                    contents: "first".into(),
                },
                None,
            )
            .await
    })?;
    let uid = initial.metadata.uid;

    kill_at(&database, "finalizer")?;
    let state = runtime.block_on(snapshot(&database, uid))?;
    assert!(state.metadata.finalizers.contains(FINALIZER));
    assert!(!destination.exists());

    kill_at(&database, "apply")?;
    let state = runtime.block_on(snapshot(&database, uid))?;
    assert_eq!(state.status.observed_generation, 0);
    assert_eq!(std::fs::read_to_string(&destination)?, "first");
    runtime.block_on(async {
        SqliteStore::<File>::open(&database)
            .await?
            .mutate(
                uid,
                state.metadata.revision,
                Mutation::Spec(File {
                    path: destination.clone(),
                    contents: "latest".into(),
                }),
            )
            .await
    })?;
    finish(&database)?;
    let state = runtime.block_on(snapshot(&database, uid))?;
    assert_eq!(state.status.observed_generation, 2);
    assert_eq!(std::fs::read_to_string(&destination)?, "latest");

    runtime.block_on(async {
        SqliteStore::<File>::open(&database)
            .await?
            .mutate(uid, state.metadata.revision, Mutation::Delete)
            .await
    })?;
    kill_at(&database, "cleanup")?;
    let state = runtime.block_on(snapshot(&database, uid))?;
    assert!(state.metadata.deletion_timestamp.is_some());
    assert!(state.metadata.finalizers.contains(FINALIZER));
    assert!(!destination.exists());
    finish(&database)?;
    runtime.block_on(async {
        assert!(
            SqliteStore::<File>::open(&database)
                .await?
                .get(uid)
                .await?
                .is_none()
        );
        Ok::<_, anyhow::Error>(())
    })?;
    Ok(())
}
