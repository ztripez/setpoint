// @locus component: setpoint.examples
// @locus depends: setpoint.api

//! Application-owned filesystem logic shared by the example and acceptance tests.

use std::{
    collections::BTreeSet,
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, Condition, ConditionStatus, Event, Mutation, Reconciler, Resource, ResourceSpec, Store,
    StoreError, async_trait,
};

pub const FINALIZER: &str = "file-replica/cleanup";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileReplica {
    pub source: PathBuf,
    pub destination: PathBuf,
}

impl ResourceSpec for FileReplica {
    const KIND: &'static str = "FileReplica";
    type Status = ReplicaStatus;
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaStatus {
    // Write-ahead ownership: persist a path before creating its file, and forget
    // it only after deletion. This survives changed intent and partial operations.
    pub managed_paths: BTreeSet<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum ReplicaError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("source and destination must be distinct absolute paths without parent components")]
    InvalidPaths,
}

pub struct ReplicaController {
    pub poll_interval: Duration,
}

#[async_trait]
impl Reconciler<FileReplica> for ReplicaController {
    type Error = ReplicaError;

    async fn reconcile(
        &self,
        mut resource: Resource<FileReplica>,
        store: Arc<dyn Store<FileReplica>>,
    ) -> Result<Action, ReplicaError> {
        let uid = resource.metadata.uid;
        let revision = resource.metadata.revision;
        if resource.metadata.deletion_timestamp.is_some() {
            if !resource.metadata.finalizers.contains(FINALIZER) {
                return Ok(Action::AwaitChange);
            }
            if let Some(path) = resource.status.data.managed_paths.iter().next().cloned() {
                remove_if_present(&path).await?;
                resource.status.data.managed_paths.remove(&path);
                store
                    .mutate(uid, revision, Mutation::Status(resource.status))
                    .await?;
                return Ok(Action::RequeueNow);
            }
            store
                .mutate(uid, revision, Mutation::RemoveFinalizer(FINALIZER.into()))
                .await?;
            return Ok(Action::AwaitChange);
        }

        validate_paths(&resource.spec)?;
        if !resource.metadata.finalizers.contains(FINALIZER) {
            store
                .mutate(uid, revision, Mutation::AddFinalizer(FINALIZER.into()))
                .await?;
            return Ok(Action::RequeueNow);
        }
        let destination = &resource.spec.destination;
        if !resource.status.data.managed_paths.contains(destination) {
            resource
                .status
                .data
                .managed_paths
                .insert(destination.clone());
            store
                .mutate(uid, revision, Mutation::Status(resource.status))
                .await?;
            return Ok(Action::RequeueNow);
        }
        if let Some(old_path) = resource
            .status
            .data
            .managed_paths
            .iter()
            .find(|path| *path != destination)
            .cloned()
        {
            remove_if_present(&old_path).await?;
            resource.status.data.managed_paths.remove(&old_path);
            store
                .mutate(uid, revision, Mutation::Status(resource.status))
                .await?;
            return Ok(Action::RequeueNow);
        }

        let contents = tokio::fs::read(&resource.spec.source).await?;
        let existing = match tokio::fs::read(destination).await {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if existing.as_ref() != Some(&contents) {
            // The example owns the complete destination file. A interrupted write
            // is repaired by comparing bytes again on the next reconciliation.
            tokio::fs::write(destination, contents).await?;
            store
                .emit(Event::new(
                    resource.reference(),
                    "file-replica",
                    "ReplicaWritten",
                    format!("Updated {}", destination.display()),
                ))
                .await?;
        }
        resource.status.observed_generation = resource.metadata.generation;
        resource.status.set_condition(Condition {
            type_: "Ready".into(),
            status: ConditionStatus::True,
            reason: Some("ContentsMatch".into()),
            message: None,
            observed_generation: Some(resource.metadata.generation),
            last_transition_time: Utc::now(),
        });
        store
            .mutate(uid, revision, Mutation::Status(resource.status))
            .await?;
        Ok(Action::RequeueAfter(self.poll_interval))
    }
}

pub fn validate_paths(spec: &FileReplica) -> Result<(), ReplicaError> {
    let valid = |path: &Path| {
        path.is_absolute() && !path.components().any(|c| matches!(c, Component::ParentDir))
    };
    if !valid(&spec.source) || !valid(&spec.destination) || spec.source == spec.destination {
        return Err(ReplicaError::InvalidPaths);
    }
    Ok(())
}

async fn remove_if_present(path: &Path) -> Result<(), std::io::Error> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}
