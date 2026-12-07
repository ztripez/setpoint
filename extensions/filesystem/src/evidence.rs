// @locus component: setpoint.filesystem

//! Shared local-file observations used by filesystem adapters.

use crate::Error;
use serde::{Deserialize, Serialize};
use std::{path::Path, time::SystemTime};

/// Metadata used to detect source changes; not a content digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FileStamp {
    /// Source length in bytes.
    pub bytes: u64,
    /// Source modification time.
    pub modified: SystemTime,
}

/// Read-only Unix attributes observed with a library file's size and modification time.
///
/// This snapshot does not authorize mutation or prove unchanged content; use the
/// owning adapter's exact-file receipt and fresh descriptor checks for writes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UnixFileAttributes {
    /// Device containing the observed inode.
    pub device: u64,
    /// Inode observed without following symbolic links.
    pub inode: u64,
    /// Permission and special bits only, excluding the file-type bits.
    pub mode: u32,
    /// Numeric owning user identifier on the observing host.
    pub uid: u32,
    /// Numeric owning group identifier on the observing host.
    pub gid: u32,
    /// Number of hard links observed for this inode.
    pub links: u64,
}

#[cfg(unix)]
impl From<&std::fs::Metadata> for UnixFileAttributes {
    fn from(metadata: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            mode: metadata.mode() & 0o7777,
            uid: metadata.uid(),
            gid: metadata.gid(),
            links: metadata.nlink(),
        }
    }
}

/// Observe an absolute regular file without following a final-component symlink.
/// This is size/time evidence, not a digest or mutation permission.
/// # Errors
/// Rejects relative paths, non-regular files, symlinks and filesystem failures.
pub async fn stamp(path: &Path) -> Result<FileStamp, Error> {
    if !path.is_absolute() {
        return Err(Error::Invalid("local file paths must be absolute".into()));
    }
    let metadata = tokio::fs::symlink_metadata(path).await?;
    if !metadata.is_file() {
        return Err(Error::Invalid("local input must be a regular file".into()));
    }
    Ok(FileStamp {
        bytes: metadata.len(),
        modified: metadata.modified()?,
    })
}

/// Complete identity and digest of a regular file held by a concrete filesystem adapter.
///
/// The receipt authorizes only the recorded path and inode with unchanged bytes;
/// a matching filename or matching digest alone does not establish ownership.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FileReceipt {
    /// Absolute path inspected or published by the owning adapter.
    pub path: std::path::PathBuf,
    /// Filesystem device at inspection/publication.
    pub device: u64,
    /// File inode at inspection/publication.
    pub inode: u64,
    /// SHA-256 of the complete bytes.
    pub sha256: String,
}
