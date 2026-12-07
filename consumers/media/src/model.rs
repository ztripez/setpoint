// @locus component: setpoint.media

//! Desired library entries and checkpointed local imports.

use std::{path::PathBuf, time::SystemTime};

use serde::{Deserialize, Serialize};
use setpoint::{ResourceId, ResourceSpec};

/// A local source to keep imported under an application-managed filename.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaItem {
    /// Canonical source path outside the managed state directory.
    pub source: PathBuf,
    /// One filename, without directory components; `.partial` is reserved.
    pub file_name: String,
}

impl ResourceSpec for MediaItem {
    const KIND: &'static str = "media/Item";
    type Status = MediaStatus;
}

/// User-facing progress derived from the current generation's import job.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum MediaStatus {
    /// No current job has been observed yet.
    #[default]
    Pending,
    /// The current job is copying or publishing its file.
    Importing {
        /// Job carrying the durable progress.
        job: ResourceId,
        /// Bytes checkpointed so far.
        copied_bytes: u64,
    },
    /// Obsolete or deleted intent is waiting for an import's finalizer.
    Cleaning {
        /// Job whose files must be removed before the item can advance.
        job: ResourceId,
    },
    /// A complete file is available in the managed library.
    Ready {
        /// Job retaining ownership of the output file.
        job: ResourceId,
        /// Absolute path of the complete imported file.
        path: PathBuf,
        /// File size in bytes.
        bytes: u64,
    },
    /// An import failed; the job retains its progress and retries with backoff.
    Blocked {
        /// Job reporting the failure.
        job: ResourceId,
        /// The latest diagnostic, such as a missing source or I/O failure.
        message: String,
    },
}

/// Immutable input for one generation of a media item's import.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportJob {
    /// Owning media item; jobs outlive deletion intent until cleanup completes.
    pub item: ResourceId,
    /// Desired generation which created this job.
    pub generation: u64,
    /// Source and filename captured from that generation.
    pub input: MediaItem,
}

impl ResourceSpec for ImportJob {
    const KIND: &'static str = "media/ImportJob";
    type Status = ImportStatus;
}

/// Durable copying state and the latest retry diagnostic.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportStatus {
    /// The checkpoint from which work resumes.
    pub phase: ImportPhase,
    /// Cleared when the next step succeeds; does not erase copy progress.
    pub last_error: Option<String>,
}

/// A bounded import step. Only complete files are published at the final path.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum ImportPhase {
    /// Source metadata has not been captured, or a changed source requires a restart.
    #[default]
    Pending,
    /// Bytes up to the offset have been flushed before the checkpoint was saved.
    Copying {
        /// Metadata used to detect source changes between chunks.
        source: SourceStamp,
        /// Offset at which the next chunk begins.
        copied_bytes: u64,
    },
    /// The staged file was renamed to its final path.
    Ready {
        /// Metadata of the source used for this copy.
        source: SourceStamp,
    },
}

/// Source change detector; this is metadata, not a cryptographic content digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceStamp {
    /// Source length when copying began.
    pub bytes: u64,
    /// Source modification time when copying began.
    pub modified: SystemTime,
}
