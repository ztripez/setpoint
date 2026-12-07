use std::{path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use setpoint::{CancellationToken, Mutation, Reconciler, Resource, ResourceId, Store};
use tokio::{fs, io::AsyncWriteExt};

use super::*;

pub(super) async fn item_step(library: &Library, uid: ResourceId) -> anyhow::Result<()> {
    item::ItemController {
        jobs: library.jobs.clone(),
        files: library.files.clone(),
    }
    .reconcile(
        library.items.get(uid).await?.context("item")?,
        library.items.clone(),
    )
    .await?;
    Ok(())
}

async fn job_step(library: &Library, uid: ResourceId) -> Result<(), Error> {
    job::ImportController {
        files: library.files.clone(),
    }
    .reconcile(
        library
            .jobs
            .get(uid)
            .await?
            .ok_or(StoreError::NotFound(uid))?,
        library.jobs.clone(),
    )
    .await?;
    Ok(())
}

pub(super) async fn create_job(library: &Library, uid: ResourceId) -> anyhow::Result<ResourceId> {
    item_step(library, uid).await?;
    item_step(library, uid).await?;
    Ok(only_job(library).await?.metadata.uid)
}

async fn only_job(library: &Library) -> anyhow::Result<Resource<ImportJob>> {
    let jobs = library.jobs().await?;
    anyhow::ensure!(jobs.len() == 1, "expected one job, got {}", jobs.len());
    jobs.into_iter().next().context("job")
}

pub(super) async fn finish_job(
    directory: &Path,
    uid: ResourceId,
) -> anyhow::Result<Resource<ImportJob>> {
    // Every step opens fresh connections and reconstructs state from SQLite.
    for _ in 0..12 {
        let library = Library::open(directory).await?;
        job_step(&library, uid).await?;
        let job = only_job(&library).await?;
        if matches!(job.status.data.phase, ImportPhase::Ready { .. }) {
            return Ok(job);
        }
    }
    anyhow::bail!("job did not complete in bounded steps")
}

#[tokio::test]
async fn chunk_checkpoints_survive_reopen_and_discard_uncommitted_bytes() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source.flac");
    // Distinct chunk patterns expose incorrect seek offsets during resume.
    let contents: Vec<_> = (0..(job::CHUNK_BYTES * 2 + 17))
        .map(|n| (n + n / job::CHUNK_BYTES).to_le_bytes()[0])
        .collect();
    fs::write(&source, &contents).await?;
    let state = temp.path().join("state");
    let library = Library::open(&state).await?;
    let item = library.add(&source, "track.flac".into()).await?;
    let uid = create_job(&library, item.metadata.uid).await?;
    for _ in 0..3 {
        job_step(&library, uid).await?;
    }
    let current = only_job(&library).await?;
    assert!(
        matches!(current.status.data.phase, ImportPhase::Copying { copied_bytes, .. } if copied_bytes == job::CHUNK_BYTES as u64)
    );
    let destination = library.files.destination(&current);
    assert!(!destination.exists());
    let mut partial = fs::OpenOptions::new()
        .append(true)
        .open(library.files.partial(uid))
        .await?;
    partial.write_all(b"uncheckpointed tail").await?;
    partial.sync_data().await?;
    drop(partial);
    drop(library);
    let completed = finish_job(&state, uid).await?;
    assert_eq!(completed.metadata.uid, uid);
    assert_eq!(fs::read(&destination).await?, contents);
    let library = Library::open(&state).await?;
    item_step(&library, item.metadata.uid).await?;
    let items = library.items().await?;
    assert_eq!(items[0].status.observed_generation, 1);
    assert!(matches!(items[0].status.data, MediaStatus::Ready { .. }));
    assert!(!library.files.partial(uid).exists());
    assert_eq!(library.jobs.events(Some(uid)).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn publication_and_cleanup_recover_before_status_is_saved() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, b"media").await?;
    let state = temp.path().join("state");
    let library = Library::open(&state).await?;
    let item = library.add(&source, "video.mkv".into()).await?;
    let uid = create_job(&library, item.metadata.uid).await?;
    for _ in 0..3 {
        job_step(&library, uid).await?;
    }
    let job = only_job(&library).await?;
    let destination = library.files.destination(&job);
    fs::rename(library.files.partial(uid), &destination).await?;
    drop(library);
    finish_job(&state, uid).await?;
    assert_eq!(fs::read(&destination).await?, b"media");
    let library = Library::open(&state).await?;
    library.delete(item.metadata.uid).await?;
    item_step(&library, item.metadata.uid).await?;
    fs::remove_file(&destination).await?;
    drop(library);
    let library = Library::open(&state).await?;
    job_step(&library, uid).await?;
    item_step(&library, item.metadata.uid).await?;
    assert_eq!(library.items().await?.len(), 0);
    assert_eq!(library.jobs().await?.len(), 0);
    assert!(!library.files.directory(uid).exists());
    assert_eq!(fs::read(source).await?, b"media");
    Ok(())
}

#[tokio::test]
async fn changed_intent_waits_for_obsolete_job_cleanup() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, vec![5; job::CHUNK_BYTES + 7]).await?;
    let state = temp.path().join("state");
    let library = Library::open(&state).await?;
    let item = library.add(&source, "old.wav".into()).await?;
    let old = create_job(&library, item.metadata.uid).await?;
    for _ in 0..3 {
        job_step(&library, old).await?;
    }
    library
        .set(item.metadata.uid, &source, "new.wav".into())
        .await?;
    item_step(&library, item.metadata.uid).await?;
    item_step(&library, item.metadata.uid).await?;
    assert_eq!(only_job(&library).await?.metadata.uid, old);
    assert!(matches!(
        library.items().await?[0].status.data,
        MediaStatus::Cleaning { .. }
    ));
    job_step(&library, old).await?;
    assert!(!library.files.directory(old).exists());
    item_step(&library, item.metadata.uid).await?;
    let new = only_job(&library).await?;
    assert_eq!(new.spec.generation, 2);
    assert_ne!(new.metadata.uid, old);
    drop(library);
    let completed = finish_job(&state, new.metadata.uid).await?;
    let library = Library::open(&state).await?;
    item_step(&library, item.metadata.uid).await?;
    assert_eq!(library.items().await?[0].status.observed_generation, 2);
    assert_eq!(
        fs::read(library.files.destination(&completed)).await?,
        fs::read(source).await?
    );
    Ok(())
}

#[tokio::test]
async fn cleanup_failure_remains_visible_and_retains_finalizers() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, b"media").await?;
    let state = temp.path().join("state");
    let library = Library::open(&state).await?;
    let item = library.add(&source, "audio.flac".into()).await?;
    let uid = create_job(&library, item.metadata.uid).await?;
    finish_job(&state, uid).await?;
    let unexpected = library.files.directory(uid).join("unmanaged");
    fs::write(&unexpected, b"keep").await?;
    library.delete(item.metadata.uid).await?;
    item_step(&library, item.metadata.uid).await?;
    assert!(job_step(&library, uid).await.is_err());
    item_step(&library, item.metadata.uid).await?;
    let current = &library.items().await?[0];
    assert_ne!(current.metadata.finalizers.len(), 0);
    assert!(matches!(current.status.data, MediaStatus::Blocked { .. }));
    assert_eq!(fs::read(&unexpected).await?, b"keep");
    fs::remove_file(unexpected).await?;
    job_step(&library, uid).await?;
    item_step(&library, item.metadata.uid).await?;
    assert_eq!(library.items().await?.len(), 0);
    Ok(())
}

async fn wait_for(
    library: &Library,
    predicate: impl Fn(&Resource<MediaItem>) -> bool,
) -> anyhow::Result<Resource<MediaItem>> {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if let Some(item) = library.items().await?.into_iter().find(&predicate) {
                return Ok(item);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

#[tokio::test]
async fn live_controllers_report_missing_sources_repair_output_and_observe_changes()
-> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, b"original").await?;
    let library = Arc::new(Library::open(temp.path().join("state")).await?);
    library.add(&source, "track.flac".into()).await?;
    fs::remove_file(&source).await?;
    let stop = CancellationToken::new();
    let app = library.clone();
    let shutdown = stop.clone();
    let runtime = tokio::spawn(async move { app.run(shutdown).await });
    let outcome = async {
        wait_for(&library, |item| {
            matches!(item.status.data, MediaStatus::Blocked { .. })
        })
        .await?;
        fs::write(&source, b"restored").await?;
        let item = wait_for(&library, |item| {
            matches!(item.status.data, MediaStatus::Ready { .. })
        })
        .await?;
        let MediaStatus::Ready { path, .. } = item.status.data else {
            anyhow::bail!("ready");
        };
        assert_eq!(fs::read(&path).await?, b"restored");
        fs::remove_file(&path).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        assert_eq!(fs::read(&path).await?, b"restored");
        fs::write(&source, b"changed content").await?;
        wait_for(&library, |item| {
            matches!(item.status.data, MediaStatus::Ready { bytes: 15, .. })
        })
        .await?;
        assert_eq!(fs::read(&path).await?, b"changed content");
        library.delete(item.metadata.uid).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !library.items().await?.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        assert_eq!(library.jobs().await?.len(), 0);
        assert!(!path.exists());
        assert!(source.exists());
        Ok::<_, anyhow::Error>(())
    }
    .await;
    stop.cancel();
    runtime.await??;
    outcome
}

#[tokio::test]
async fn input_validation_prevents_path_escape_and_managed_sources() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, b"media").await?;
    let library = Library::open(temp.path().join("state")).await?;
    for name in [
        "",
        ".",
        "..",
        "../escape",
        "/absolute",
        "a/b",
        "a\\b",
        ".partial",
    ] {
        assert!(
            library.add(&source, name.into()).await.is_err(),
            "accepted {name}"
        );
    }
    assert!(library.add(temp.path(), "directory".into()).await.is_err());
    assert!(
        library
            .add(&library.files.root.join("state.sqlite"), "database".into())
            .await
            .is_err()
    );
    assert_eq!(library.items().await?.len(), 0);
    Ok(())
}

#[tokio::test]
async fn changed_source_restarts_an_incomplete_copy() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, vec![1; job::CHUNK_BYTES + 7]).await?;
    let state = temp.path().join("state");
    let library = Library::open(&state).await?;
    let item = library.add(&source, "track".into()).await?;
    let uid = create_job(&library, item.metadata.uid).await?;
    for _ in 0..3 {
        job_step(&library, uid).await?;
    }
    fs::write(&source, b"replacement").await?;
    job_step(&library, uid).await?;
    assert_eq!(
        only_job(&library).await?.status.data.phase,
        ImportPhase::Pending
    );
    let done = finish_job(&state, uid).await?;
    assert_eq!(
        fs::read(library.files.destination(&done)).await?,
        b"replacement"
    );
    Ok(())
}

#[tokio::test]
async fn job_created_before_parent_status_is_adopted_after_reopen() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, b"").await?;
    let state = temp.path().join("state");
    let library = Library::open(&state).await?;
    let item = library.add(&source, "empty".into()).await?;
    let uid = create_job(&library, item.metadata.uid).await?;
    assert_eq!(library.items().await?[0].status.data, MediaStatus::Pending);
    drop(library);
    let library = Library::open(&state).await?;
    item_step(&library, item.metadata.uid).await?;
    assert_eq!(only_job(&library).await?.metadata.uid, uid);
    let done = finish_job(&state, uid).await?;
    assert_eq!(fs::read(library.files.destination(&done)).await?.len(), 0);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn job_directory_symlink_is_rejected_without_touching_its_target() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, b"original").await?;
    let library = Library::open(temp.path().join("state")).await?;
    let item = library.add(&source, "source".into()).await?;
    let uid = create_job(&library, item.metadata.uid).await?;
    job_step(&library, uid).await?;
    std::os::unix::fs::symlink(temp.path(), library.files.directory(uid))?;
    assert!(matches!(
        job_step(&library, uid).await,
        Err(Error::Invalid(_))
    ));
    let job = only_job(&library).await?;
    library
        .jobs
        .mutate(uid, job.metadata.revision, Mutation::Delete)
        .await?;
    assert!(matches!(
        job_step(&library, uid).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(fs::read(source).await?, b"original");
    Ok(())
}

#[tokio::test]
async fn missing_staging_does_not_adopt_an_old_output_of_equal_size() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    fs::write(&source, b"old").await?;
    let state = temp.path().join("state");
    let library = Library::open(&state).await?;
    let item = library.add(&source, "track".into()).await?;
    let uid = create_job(&library, item.metadata.uid).await?;
    let mut previous = finish_job(&state, uid).await?;
    let destination = library.files.destination(&previous);
    fs::write(&source, b"new").await?;
    // Begin another copy with the old published file still available.
    previous.status.data.phase = ImportPhase::Pending;
    library
        .jobs
        .mutate(
            uid,
            previous.metadata.revision,
            Mutation::Status(previous.status),
        )
        .await?;
    job_step(&library, uid).await?;
    job_step(&library, uid).await?;
    fs::remove_file(library.files.partial(uid)).await?;
    job_step(&library, uid).await?;
    assert_eq!(
        only_job(&library).await?.status.data.phase,
        ImportPhase::Pending
    );
    assert_eq!(fs::read(&destination).await?, b"old");
    finish_job(&state, uid).await?;
    assert_eq!(fs::read(destination).await?, b"new");
    Ok(())
}
