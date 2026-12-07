// @locus component: setpoint.filesystem

//! Byte-level transfer primitives; the caller authorizes and owns staging and destination names.
use crate::{FileStamp, stamp};
use sha2::{Digest, Sha256};
use std::{io::ErrorKind, path::Path};
use tokio::{fs, io::AsyncReadExt};

/// Bounded copy/hash buffer shared by transfer operations.
pub const CHUNK: usize = 1024 * 1024;

/// Transfer failure, retaining the distinction between evidence reads and operation refusal.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A source or staging observation failed before it could establish file evidence.
    #[error("file observation failed: {0}")]
    Observation(#[source] crate::Error),
    /// Filesystem mutation or byte IO failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// A transfer precondition or retained checkpoint no longer holds.
    #[error("invalid transfer: {0}")]
    Invalid(String),
}
/// Read regular-file evidence for a transfer.
/// # Errors
/// Returns an observation failure for missing, changed-type or inaccessible paths.
pub async fn file_stamp(path: &Path) -> Result<FileStamp, Error> {
    stamp(path).await.map_err(Error::Observation)
}
/// Check whether a name exists without following its final symlink.
/// # Errors
/// Returns filesystem failures other than confirmed absence.
pub async fn exists(path: &Path) -> Result<bool, std::io::Error> {
    match fs::symlink_metadata(path).await {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}
/// Compare regular-file identity, not merely contents.
/// # Errors
/// Returns metadata failures or an explicit unsupported-platform error.
#[cfg(unix)]
pub async fn same_file(a: &Path, b: &Path) -> Result<bool, Error> {
    use std::os::unix::fs::MetadataExt;
    let a = fs::symlink_metadata(a).await?;
    let b = fs::symlink_metadata(b).await?;
    Ok(a.is_file() && b.is_file() && a.dev() == b.dev() && a.ino() == b.ino())
}
/// Compare regular-file identity, refusing unsupported platforms.
/// # Errors
/// Always returns an unsupported-platform error.
#[cfg(not(unix))]
pub async fn same_file(_a: &Path, _b: &Path) -> Result<bool, Error> {
    Err(Error::Invalid(
        "publication recovery requires a filesystem identity implementation on this platform"
            .into(),
    ))
}
/// Hash complete bytes with a bounded buffer. The caller verifies path identity around this read.
/// # Errors
/// Returns open/read failures.
pub async fn digest(path: &Path) -> Result<String, std::io::Error> {
    let mut file = fs::File::open(path).await?;
    let mut buffer = vec![0; CHUNK];
    let mut hash = Sha256::new();
    loop {
        let bytes = file.read(&mut buffer).await?;
        if bytes == 0 {
            break;
        }
        hash.update(&buffer[..bytes]);
    }
    Ok(hex::encode(hash.finalize()))
}
/// Publish owned staging to an explicitly authorized, absent destination without replacement.
///
/// The caller must validate trusted parent directories, staging bytes and current authority
/// before calling. Staging and target must support a same-filesystem hard link. Replay succeeds
/// only when both names identify the same regular inode. This leaves staging for caller cleanup.
/// # Errors
/// Rejects changed staging, destination collisions, unsupported identity checks and IO failures.
pub async fn publish_new(staging: &Path, target: &Path, expected: &FileStamp) -> Result<(), Error> {
    if !target.is_absolute() {
        return Err(Error::Invalid(
            "publication destination must be absolute".into(),
        ));
    }
    let parent = target
        .parent()
        .ok_or_else(|| Error::Invalid("publication has no parent directory".into()))?;
    if file_stamp(staging).await? != *expected {
        return Err(Error::Invalid(
            "staging changed before publication commit".into(),
        ));
    }
    match fs::hard_link(staging, target).await {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            if !same_file(staging, target).await? {
                return Err(Error::Invalid(
                    "library destination collision; existing file retained".into(),
                ));
            }
        }
        Err(error) => return Err(error.into()),
    }
    fs::File::open(parent).await?.sync_all().await?;
    Ok(())
}
