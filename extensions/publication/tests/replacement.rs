//! Plain-text upgrade transactions, independent of ARR schemas, media policy and providers.
use setpoint_filesystem::{FileStamp, transfer};
use setpoint_publication::replacement::{Paths, commit_lock};
use tokio::fs;

struct Fixture {
    _directory: tempfile::TempDir,
    paths: Paths,
    previous: FileStamp,
    previous_hash: String,
    output: FileStamp,
    output_hash: String,
}
impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let directory = tempfile::tempdir()?;
        let paths = Paths {
            staging: directory.path().join("draft.txt"),
            destination: directory.path().join("document.txt"),
            backup: directory.path().join("previous.txt"),
            swap: directory.path().join("swap.txt"),
            lock: directory.path().join("upgrade.lock"),
        };
        fs::write(&paths.destination, b"previous document").await?;
        fs::write(&paths.staging, b"new document").await?;
        Ok(Self {
            previous: transfer::file_stamp(&paths.destination).await?,
            previous_hash: transfer::digest(&paths.destination).await?,
            output: transfer::file_stamp(&paths.staging).await?,
            output_hash: transfer::digest(&paths.staging).await?,
            paths,
            _directory: directory,
        })
    }
    async fn prepare(&self) -> anyhow::Result<setpoint_publication::replacement::Prepared> {
        Ok(self
            .paths
            .clone()
            .prepare(&self.previous, &self.previous_hash)
            .await?)
    }
    async fn recover(&self) -> anyhow::Result<bool> {
        Ok(self
            .paths
            .recover(
                &self.previous,
                &self.previous_hash,
                &self.output,
                &self.output_hash,
            )
            .await?)
    }
}

#[tokio::test]
async fn lost_ack_recovers_retained_text_and_replay_does_not_replace_it_again() -> anyhow::Result<()>
{
    let f = Fixture::new().await?;
    assert!(!f.recover().await?);
    f.prepare().await?.commit(&f.output).await?;
    assert!(f.recover().await?);
    // Reconstruct the transaction from frozen names and fingerprints, as after a restart.
    f.paths
        .clone()
        .prepare(&f.previous, &f.previous_hash)
        .await?
        .commit(&f.output)
        .await?;
    assert_eq!(fs::read(&f.paths.destination).await?, b"new document");
    assert_eq!(fs::read(&f.paths.backup).await?, b"previous document");
    assert!(transfer::same_file(&f.paths.staging, &f.paths.destination).await?);
    assert!(!transfer::exists(&f.paths.swap).await?);
    Ok(())
}

#[tokio::test]
async fn revoked_authority_drops_transaction_and_cleanup_preserves_predecessor()
-> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let prepared = f.prepare().await?;
    // A controller may decline commit after its post-prepare authorization check.
    drop(prepared);
    f.paths.cleanup_swap().await?;
    assert_eq!(fs::read(&f.paths.destination).await?, b"previous document");
    assert!(transfer::same_file(&f.paths.backup, &f.paths.destination).await?);
    assert_eq!(fs::read(&f.paths.staging).await?, b"new document");
    assert!(!f.recover().await?);
    Ok(())
}

#[tokio::test]
async fn live_transaction_excludes_other_cooperative_transitions() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let prepared = f.prepare().await?;
    assert!(f.prepare().await.is_err());
    assert!(commit_lock(f.paths.lock.clone()).await.is_err());
    drop(prepared);
    f.prepare().await?.commit(&f.output).await?;
    Ok(())
}

#[tokio::test]
async fn foreign_private_names_and_equal_content_destination_are_not_adopted() -> anyhow::Result<()>
{
    for mode in ["backup", "swap", "destination"] {
        let f = Fixture::new().await?;
        match mode {
            "backup" => fs::write(&f.paths.backup, b"foreign backup").await?,
            "swap" => fs::write(&f.paths.swap, b"new document").await?,
            _ => {
                drop(f.prepare().await?);
                fs::remove_file(&f.paths.destination).await?;
                fs::write(&f.paths.destination, b"previous document").await?;
            }
        }
        assert!(f.prepare().await.is_err(), "{mode}");
        assert_eq!(fs::read(&f.paths.destination).await?, b"previous document");
        if mode == "swap" {
            assert!(f.paths.cleanup_swap().await.is_err());
            assert_eq!(fs::read(&f.paths.swap).await?, b"new document");
        }
    }
    Ok(())
}

#[tokio::test]
async fn changes_after_preparation_prevent_commit_and_retain_backup() -> anyhow::Result<()> {
    for mode in ["staging", "destination", "swap"] {
        let f = Fixture::new().await?;
        let prepared = f.prepare().await?;
        let path = match mode {
            "staging" => &f.paths.staging,
            "destination" => &f.paths.destination,
            _ => &f.paths.swap,
        };
        fs::remove_file(path).await?;
        fs::write(path, b"foreign changed data").await?;
        assert!(prepared.commit(&f.output).await.is_err(), "{mode}");
        assert_eq!(fs::read(&f.paths.backup).await?, b"previous document");
    }
    Ok(())
}

#[tokio::test]
async fn recovery_requires_both_new_bytes_and_retained_predecessor() -> anyhow::Result<()> {
    for mode in [
        "missing backup",
        "changed backup",
        "changed output",
        "foreign destination",
    ] {
        let f = Fixture::new().await?;
        f.prepare().await?.commit(&f.output).await?;
        match mode {
            "missing backup" => fs::remove_file(&f.paths.backup).await?,
            "changed backup" => fs::write(&f.paths.backup, b"changed").await?,
            "changed output" => fs::write(&f.paths.destination, b"changed").await?,
            _ => {
                fs::remove_file(&f.paths.destination).await?;
                fs::write(&f.paths.destination, b"new document").await?;
            }
        }
        if mode == "foreign destination" {
            assert!(!f.recover().await?);
        } else {
            assert!(f.recover().await.is_err(), "{mode}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn aliases_and_non_regular_locks_are_refused_before_mutation() -> anyhow::Result<()> {
    let mut f = Fixture::new().await?;
    let original = f.paths.clone();
    f.paths.backup = f.paths.destination.clone();
    assert!(f.prepare().await.is_err());
    f.paths = original;
    fs::create_dir(&f.paths.lock).await?;
    assert!(f.prepare().await.is_err());
    assert!(!transfer::exists(&f.paths.backup).await?);
    assert_eq!(fs::read(&f.paths.destination).await?, b"previous document");
    Ok(())
}
