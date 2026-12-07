// @locus component: setpoint.media
// @locus depends: setpoint.api

//! A local media library using only Setpoint's public resource and controller APIs.
//!
//! Run one logical runtime per state directory. Sources remain application-external;
//! the state directory and imported files are exclusively managed by this consumer.

mod ffprobe;
mod files;
mod item;
mod job;
mod model;
mod probe;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use setpoint::{
    CancellationToken, Controller, Mutation, Resource, ResourceId, Runtime, RuntimeError,
    SqliteStore, Store, StoreError,
};

pub use ffprobe::{
    ContainerMetadata, Ffprobe, MediaMetadata, ProbeError, ProbeVersion, StreamMetadata,
};
pub use model::{ImportJob, ImportPhase, ImportStatus, MediaItem, MediaStatus, SourceStamp};
pub use probe::{MediaProbe, ProbeInput, ProbeStatus};

/// Consumer failures, preserving storage and filesystem error sources.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The metadata provider failed or returned invalid output.
    #[error(transparent)]
    Probe(#[from] ProbeError),
    /// A resource read, mutation, or database operation failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// A filesystem operation failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The controller runtime could not continue.
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    /// The request or managed filesystem violates the consumer's contract.
    #[error("invalid media import: {0}")]
    Invalid(String),
}

/// Durable resources and managed paths for one local library.
#[derive(Clone)]
pub struct Library {
    items: Arc<SqliteStore<MediaItem>>,
    jobs: Arc<SqliteStore<ImportJob>>,
    probes: Arc<SqliteStore<MediaProbe>>,
    provider: Ffprobe,
    files: files::LibraryFiles,
}

impl Library {
    /// Open or create a dedicated directory containing `state.sqlite` and `files/`.
    /// # Errors
    /// Returns filesystem, database, or invalid managed-directory errors.
    pub async fn open(directory: impl AsRef<Path>) -> Result<Self, Error> {
        let files = files::LibraryFiles::open(directory.as_ref()).await?;
        let database = files.root.join("state.sqlite");
        Ok(Self {
            items: Arc::new(SqliteStore::open(&database).await?),
            jobs: Arc::new(SqliteStore::open(&database).await?),
            probes: Arc::new(SqliteStore::open(&database).await?),
            provider: Ffprobe::default(),
            files,
        })
    }

    /// Choose the local ffprobe executable used by this library's runtime.
    #[must_use]
    pub fn with_ffprobe(mut self, program: impl Into<PathBuf>) -> Self {
        self.provider = Ffprobe::new(program);
        self
    }

    /// Create a durable request to keep metadata current for an item.
    ///
    /// Returns the independent request UUID. The runtime may begin before import
    /// completes. Repeated calls create independent requests.
    /// # Errors
    /// Returns missing/deleting item or storage errors.
    pub async fn probe(&self, item: ResourceId) -> Result<Resource<MediaProbe>, Error> {
        let current = self
            .items
            .get(item)
            .await?
            .ok_or(StoreError::NotFound(item))?;
        if current.metadata.deletion_timestamp.is_some() {
            return Err(StoreError::Deleting(item).into());
        }
        Ok(self.probes.create(MediaProbe { item }, None).await?)
    }

    /// Read metadata requests and their current progress, observations, or diagnostics.
    /// # Errors
    /// Returns storage or decoding errors.
    pub async fn probes(&self) -> Result<Vec<Resource<MediaProbe>>, Error> {
        Ok(self.probes.list().await?)
    }

    /// Cancel a metadata request; imports and source files are unaffected.
    /// # Errors
    /// Returns missing-request, revision conflict, or storage errors.
    pub async fn unprobe(&self, uid: ResourceId) -> Result<(), Error> {
        let current = self
            .probes
            .get(uid)
            .await?
            .ok_or(StoreError::NotFound(uid))?;
        self.probes
            .mutate(uid, current.metadata.revision, Mutation::Delete)
            .await?;
        Ok(())
    }

    /// Request an import. Relative source paths are resolved at this call.
    /// # Errors
    /// Rejects invalid filenames, non-files, sources inside the state directory,
    /// inaccessible paths, and storage failures.
    pub async fn add(
        &self,
        source: &Path,
        file_name: String,
    ) -> Result<Resource<MediaItem>, Error> {
        let spec = self.files.input(source, file_name).await?;
        Ok(self.items.create(spec, None).await?)
    }

    /// Replace desired input. The controller cleans obsolete jobs before importing it.
    /// # Errors
    /// Returns input validation failures, missing/deleting items, or revision conflicts.
    pub async fn set(
        &self,
        uid: ResourceId,
        source: &Path,
        file_name: String,
    ) -> Result<(), Error> {
        let spec = self.files.input(source, file_name).await?;
        let current = self
            .items
            .get(uid)
            .await?
            .ok_or(StoreError::NotFound(uid))?;
        self.items
            .mutate(uid, current.metadata.revision, Mutation::Spec(spec))
            .await?;
        Ok(())
    }

    /// Request deletion of imported files and their resources; the source is retained.
    /// # Errors
    /// Returns missing-item, revision conflict, or backend failures.
    pub async fn delete(&self, uid: ResourceId) -> Result<(), Error> {
        let current = self
            .items
            .get(uid)
            .await?
            .ok_or(StoreError::NotFound(uid))?;
        self.items
            .mutate(uid, current.metadata.revision, Mutation::Delete)
            .await?;
        Ok(())
    }

    /// Read authoritative items, including cleanup in progress.
    /// # Errors
    /// Returns storage or payload decoding failures.
    pub async fn items(&self) -> Result<Vec<Resource<MediaItem>>, Error> {
        Ok(self.items.list().await?)
    }

    /// Read import progress and diagnostics.
    /// # Errors
    /// Returns storage or payload decoding failures.
    pub async fn jobs(&self) -> Result<Vec<Resource<ImportJob>>, Error> {
        Ok(self.jobs.list().await?)
    }

    /// Run import, item, and metadata controllers until cancellation, then drain steps.
    ///
    /// Only one call may be active for a given state directory across all processes.
    /// # Errors
    /// Returns runtime infrastructure failures. Import I/O failures are recorded in
    /// job status and retried with Setpoint's default backoff.
    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), Error> {
        let mut runtime = Runtime::new();
        runtime.register(
            Controller::new(
                "media-items",
                self.items.clone(),
                item::ItemController {
                    jobs: self.jobs.clone(),
                    files: self.files.clone(),
                },
            )
            .watches_all(self.jobs.watch().await?),
        )?;
        runtime.register(Controller::new(
            "media-imports",
            self.jobs.clone(),
            job::ImportController {
                files: self.files.clone(),
            },
        ))?;
        runtime.register(
            Controller::new(
                "media-probes",
                self.probes.clone(),
                probe::ProbeController {
                    items: self.items.clone(),
                    jobs: self.jobs.clone(),
                    files: self.files.clone(),
                    provider: self.provider.clone(),
                },
            )
            .watches_all(self.items.watch().await?)
            .watches_all(self.jobs.watch().await?),
        )?;
        runtime.run(shutdown).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod probe_tests;
