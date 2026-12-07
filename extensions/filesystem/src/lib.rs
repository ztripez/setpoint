// @locus component: setpoint.filesystem

//! Filesystem evidence and mechanics for explicitly authorized application controllers.
//! Trusted directories are required; these path-based helpers do not defeat hostile races.
//! Evidence is not authorization. Callers retain finalizers, guards, journals and replacement policy.
pub mod copying;
mod evidence;
pub mod owned_files;
pub mod transfer;
pub use evidence::{FileReceipt, FileStamp, UnixFileAttributes, stamp};
pub use owned_files::OwnedFiles;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Observed byte source; its adapter must independently authorize its use.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSource {
    /// Absolute readable regular file.
    pub path: PathBuf,
    /// Observed size/time evidence; this alone does not prove byte identity.
    pub stamp: FileStamp,
}

/// Invalid filesystem evidence or an underlying filesystem failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Filesystem access failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Input violates the filesystem operation's contract.
    #[error("invalid filesystem input: {0}")]
    Invalid(String),
}
