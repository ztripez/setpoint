// @locus component: setpoint.git
// @locus depends: setpoint.api

//! Durable publication of content-addressed artifacts to an operator-selected Git branch.

mod git;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use setpoint::{Action, Mutation, Reconciler, Resource, ResourceSpec, Store, async_trait};

/// An immutable request to publish the files of one artifact manifest.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GitOutput {
    /// Alias of the host-configured repository.
    pub repository: String,
    /// Host-configured branch, without the refs/heads prefix.
    pub branch: String,
    /// SHA-256 of the exact JSON manifest bytes, prefixed with sha256:.
    pub manifest: String,
    /// New directory relative to the branch root.
    pub destination: String,
    /// Commit message for a newly created publication.
    pub commit_message: String,
}

impl ResourceSpec for GitOutput {
    const KIND: &'static str = "setpoint/GitOutput.v1alpha1";
    type Status = GitOutputStatus;
}

/// Delivery progress retained in the Setpoint store.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct GitOutputStatus {
    prepared: Option<Prepared>,
    /// Confirmed commit, recorded after observing it in remote branch history.
    pub publication: Option<Publication>,
    /// The latest concrete obstruction or retryable delivery failure.
    pub problem: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Prepared {
    spec: GitOutput,
    remote: String,
    parent: String,
    commit: String,
}

/// Receipt for a confirmed remote publication.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Publication {
    /// Published commit object ID.
    pub commit: String,
    /// Host-configured commit URL with the object ID appended.
    pub link: String,
}

/// Operator configuration for the single results branch and its private Git state.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    /// Alias accepted in output specs.
    pub repository: String,
    /// Git remote URL or absolute local repository path.
    pub remote: String,
    /// Existing branch to fetch and advance.
    pub branch: String,
    /// Commit URL prefix, including any required delimiter.
    pub commit_url_prefix: String,
    /// Directory holding files named by their lowercase SHA-256 digests.
    pub artifacts: PathBuf,
    /// Private bare Git repository, initialized by the publisher.
    pub git_directory: PathBuf,
}

impl Target {
    /// Validate that an output addresses this configured branch and has a safe path.
    /// # Errors
    /// Returns an error for an unconfigured target or an invalid request.
    pub fn admit(&self, spec: &GitOutput) -> Result<()> {
        ensure!(
            !self.repository.is_empty()
                && spec.repository == self.repository
                && spec.branch == self.branch,
            "unconfigured Git target {}/{}",
            spec.repository,
            spec.branch
        );
        ensure!(
            spec.manifest
                .strip_prefix("sha256:")
                .is_some_and(git::valid_digest),
            "manifest must have a lowercase sha256 digest"
        );
        ensure!(
            git::valid_path(&spec.destination),
            "invalid destination path"
        );
        ensure!(
            !spec.commit_message.trim().is_empty() && !spec.commit_message.contains('\0'),
            "invalid commit message"
        );
        Ok(())
    }
}

/// A failed reconciliation, eligible for the runtime's durable backoff.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ReconcileError(#[from] anyhow::Error);

/// Publishes immutable directories to one configured branch using one local Git writer.
pub struct GitOutputController {
    target: Arc<Target>,
    writer: tokio::sync::Mutex<()>,
}

impl GitOutputController {
    /// Open a controller for an operator-selected target.
    /// # Errors
    /// Returns an error for an invalid branch or private repository configuration.
    pub fn new(target: Target) -> Result<Self> {
        ensure!(
            target.git_directory.is_absolute() && target.artifacts.is_absolute(),
            "Git state and artifacts require absolute paths"
        );
        ensure!(
            !target.remote.is_empty() && !target.commit_url_prefix.is_empty(),
            "remote and commit URL prefix are required"
        );
        git::validate_branch(&target.branch)?;
        Ok(Self {
            target: Arc::new(target),
            writer: tokio::sync::Mutex::new(()),
        })
    }

    async fn publish(
        &self,
        output: &mut Resource<GitOutput>,
        store: &dyn Store<GitOutput>,
    ) -> Result<Action> {
        let target = self.target.clone();
        let snapshot = output.clone();
        let plan = tokio::task::spawn_blocking(move || git::prepare(&target, &snapshot)).await??;
        match plan {
            git::Plan::Conflict(message) => {
                output.status.data.problem = Some(message);
                checkpoint(output, store).await?;
                Ok(Action::AwaitChange)
            }
            git::Plan::Published(commit) => {
                self.confirm(output, store, commit).await?;
                Ok(Action::AwaitChange)
            }
            git::Plan::Push(prepared) => {
                let commit = prepared.commit.clone();
                output.status.data.prepared = Some(prepared);
                checkpoint(output, store).await?;
                self.push(output, store, commit).await?;
                Ok(Action::AwaitChange)
            }
        }
    }

    async fn push(
        &self,
        output: &mut Resource<GitOutput>,
        store: &dyn Store<GitOutput>,
        commit: String,
    ) -> Result<()> {
        let target = self.target.clone();
        let publication =
            tokio::task::spawn_blocking(move || git::push(&target, &commit)).await??;
        self.confirm(output, store, publication).await
    }

    async fn confirm(
        &self,
        output: &mut Resource<GitOutput>,
        store: &dyn Store<GitOutput>,
        commit: String,
    ) -> Result<()> {
        output.status.observed_generation = output.metadata.generation;
        output.status.data.publication = Some(Publication {
            link: format!("{}{commit}", self.target.commit_url_prefix),
            commit,
        });
        output.status.data.problem = None;
        checkpoint(output, store).await
    }
}

async fn checkpoint(output: &mut Resource<GitOutput>, store: &dyn Store<GitOutput>) -> Result<()> {
    *output = store
        .mutate(
            output.metadata.uid,
            output.metadata.revision,
            Mutation::Status(output.status.clone()),
        )
        .await?
        .context("Git output was deleted")?;
    Ok(())
}

#[async_trait]
impl Reconciler<GitOutput> for GitOutputController {
    type Error = ReconcileError;

    async fn reconcile(
        &self,
        resource: Resource<GitOutput>,
        store: Arc<dyn Store<GitOutput>>,
    ) -> Result<Action, ReconcileError> {
        let _writer = self.writer.lock().await;
        let Some(mut output) = store
            .get(resource.metadata.uid)
            .await
            .map_err(anyhow::Error::from)?
        else {
            return Ok(Action::AwaitChange);
        };
        if output.metadata.deletion_timestamp.is_some() {
            return Ok(Action::AwaitChange);
        }
        let validation = self.target.admit(&output.spec).and_then(|()| {
            ensure!(
                output.metadata.generation == 1,
                "Git output is immutable; declare a new output for a different result"
            );
            if let Some(prepared) = &output.status.data.prepared {
                ensure!(
                    prepared.spec == output.spec && prepared.remote == self.target.remote,
                    "Git target or output differs from the prepared publication"
                );
            }
            Ok(())
        });
        if let Err(error) = validation {
            output.status.data.problem = Some(error.to_string());
            checkpoint(&mut output, store.as_ref()).await?;
            return Ok(Action::AwaitChange);
        }
        if output.status.data.publication.is_some() {
            return Ok(Action::AwaitChange);
        }
        match self.publish(&mut output, store.as_ref()).await {
            Ok(action) => Ok(action),
            Err(error) => {
                output.status.data.problem = Some(format!("{error:#}"));
                checkpoint(&mut output, store.as_ref()).await?;
                Err(error.into())
            }
        }
    }
}

/// Load a JSON target configuration from an operator-owned file.
/// # Errors
/// Returns read or JSON decoding errors.
pub fn read_target(path: &Path) -> Result<Target> {
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}
