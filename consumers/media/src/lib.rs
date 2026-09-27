//! A local media library using only Setpoint's public resource and controller APIs.
//!
//! Run one logical runtime per state directory. Sources remain application-external;
//! the state directory and imported files are exclusively managed by this consumer.

mod files;
mod item;
mod job;
mod model;

use std::{path::Path, sync::Arc};

use setpoint::{
    CancellationToken, Controller, Mutation, Resource, ResourceId, Runtime, RuntimeError,
    SqliteStore, Store, StoreError,
};

pub use model::{ImportJob, ImportPhase, ImportStatus, MediaItem, MediaStatus, SourceStamp};

/// Consumer failures, preserving storage and filesystem error sources.
#[derive(Debug, thiserror::Error)]
pub enum Error {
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
            files,
        })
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

    /// Run both controllers until cancellation, then drain active steps.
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
        runtime.run(shutdown).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
