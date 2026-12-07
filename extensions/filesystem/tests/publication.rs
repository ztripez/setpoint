//! Publishing a text file, replaying a lost checkpoint, and cleaning up owned staging files.
use setpoint::ResourceId;
use setpoint_filesystem::{
    FileSource, OwnedFiles,
    copying::{Progress, step},
    stamp,
    transfer::{digest, publish_new, same_file},
};
use tokio::fs;

#[tokio::test]
async fn plain_text_publication_replays_a_lost_checkpoint_and_survives_staging_cleanup()
-> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("source.txt");
    let target = dir.path().join("published.txt");
    fs::write(&source, b"ordinary document bytes").await?;
    let source = FileSource {
        stamp: stamp(&source).await?,
        path: source,
    };
    let state = dir.path().join("state");
    let files = OwnedFiles::open(&state, "documents").await?;
    let uid = ResourceId::new_v4();
    files.prepare(uid, "output.txt").await?;
    let partial = files.partial(uid);
    let Progress::Complete { output, sha256 } = step(&source, &partial, 0).await? else {
        anyhow::bail!("small document did not finish");
    };
    assert_eq!(sha256, digest(&source.path).await?);
    publish_new(&partial, &target, &output).await?;
    // Lose the caller's completion checkpoint and reopen its path utility.
    drop(files);
    let files = OwnedFiles::open(&state, "documents").await?;
    publish_new(&files.partial(uid), &target, &output).await?;
    assert!(same_file(&partial, &target).await?);
    files.cleanup(uid, "output.txt").await?;
    assert!(!files.directory(uid).exists());
    assert_eq!(fs::read(&target).await?, b"ordinary document bytes");
    assert_eq!(fs::read(&source.path).await?, b"ordinary document bytes");
    Ok(())
}

#[tokio::test]
async fn matching_bytes_do_not_authorize_overwrite_or_replay() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let partial = dir.path().join("partial");
    let target = dir.path().join("target");
    fs::write(&partial, b"same bytes").await?;
    fs::write(&target, b"same bytes").await?;
    let expected = stamp(&partial).await?;
    assert!(publish_new(&partial, &target, &expected).await.is_err());
    assert!(!same_file(&partial, &target).await?);
    assert_eq!(fs::read(&target).await?, b"same bytes");
    fs::remove_file(&target).await?;
    fs::write(&partial, b"changed staging bytes").await?;
    assert!(publish_new(&partial, &target, &expected).await.is_err());
    assert!(!target.exists());
    Ok(())
}

#[tokio::test]
async fn owned_paths_reject_traversal_and_unexpected_cleanup_entries() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let state = dir.path().join("state");
    assert!(OwnedFiles::open(&state, "../outside").await.is_err());
    assert!(!state.exists());
    let files = OwnedFiles::open(&state, "documents").await?;
    let uid = ResourceId::new_v4();
    for name in [
        "",
        "..",
        "../escape",
        "/absolute",
        ".partial",
        "a/b",
        "a\\b",
    ] {
        assert!(files.prepare(uid, name).await.is_err());
    }
    files.prepare(uid, "owned.txt").await?;
    let unexpected = files.directory(uid).join("someone-elses.txt");
    fs::write(&unexpected, b"retain").await?;
    assert!(files.cleanup(uid, "owned.txt").await.is_err());
    assert_eq!(fs::read(&unexpected).await?, b"retain");
    assert!(files.directory(uid).exists());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_sources_targets_and_owned_directories_are_refused() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let real = dir.path().join("real");
    let partial = dir.path().join("partial");
    let target = dir.path().join("target");
    fs::write(&real, b"keep").await?;
    fs::symlink(&real, &partial).await?;
    assert!(stamp(&partial).await.is_err());
    let expected = stamp(&real).await?;
    assert!(publish_new(&partial, &target, &expected).await.is_err());
    assert!(!target.exists());
    fs::remove_file(&partial).await?;
    fs::write(&partial, b"new").await?;
    fs::symlink(&real, &target).await?;
    assert!(
        publish_new(&partial, &target, &stamp(&partial).await?)
            .await
            .is_err()
    );
    let files = OwnedFiles::open(dir.path().join("state"), "documents").await?;
    let uid = ResourceId::new_v4();
    fs::create_dir(files.root().join("documents")).await?;
    fs::symlink(dir.path(), files.directory(uid)).await?;
    assert!(files.prepare(uid, "real").await.is_err());
    assert!(files.cleanup(uid, "real").await.is_err());
    assert_eq!(fs::read(&real).await?, b"keep");
    Ok(())
}
