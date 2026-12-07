// @locus component: setpoint.examples
// @locus depends: setpoint.api

//! Two application controllers coordinating a request and a durable computation job.

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, Controller, Mutation, Reconciler, Resource, ResourceId, ResourceSpec, Runtime,
    RuntimeError, Store, StoreError, async_trait,
};

const FINALIZER: &str = "square-request/jobs";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SquareRequest {
    pub value: u32,
}

impl ResourceSpec for SquareRequest {
    const KIND: &'static str = "SquareRequest";
    type Status = RequestPhase;
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum RequestPhase {
    #[default]
    Pending,
    Working {
        job: ResourceId,
    },
    Complete {
        job: ResourceId,
        result: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SquareJob {
    pub parent: ResourceId,
    pub parent_generation: u64,
    pub value: u32,
}

impl ResourceSpec for SquareJob {
    const KIND: &'static str = "SquareJob";
    type Status = JobPhase;
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum JobPhase {
    #[default]
    Pending,
    Running {
        ready_at: DateTime<Utc>,
    },
    Complete {
        result: u64,
    },
}

pub struct RequestController {
    pub jobs: Arc<dyn Store<SquareJob>>,
}

#[async_trait]
impl Reconciler<SquareRequest> for RequestController {
    type Error = StoreError;

    async fn reconcile(
        &self,
        mut resource: Resource<SquareRequest>,
        store: Arc<dyn Store<SquareRequest>>,
    ) -> Result<Action, StoreError> {
        let uid = resource.metadata.uid;
        let revision = resource.metadata.revision;
        let deleting = resource.metadata.deletion_timestamp.is_some();
        if !deleting && !resource.metadata.finalizers.contains(FINALIZER) {
            store
                .mutate(uid, revision, Mutation::AddFinalizer(FINALIZER.into()))
                .await?;
            return Ok(Action::RequeueNow);
        }
        let jobs: Vec<_> = self
            .jobs
            .list()
            .await?
            .into_iter()
            .filter(|job| job.spec.parent == uid)
            .collect();
        if let Some(obsolete) = jobs
            .iter()
            .find(|job| deleting || job.spec.parent_generation != resource.metadata.generation)
        {
            self.jobs
                .mutate(
                    obsolete.metadata.uid,
                    obsolete.metadata.revision,
                    Mutation::Delete,
                )
                .await?;
            return Ok(Action::RequeueNow);
        }
        if deleting {
            store
                .mutate(uid, revision, Mutation::RemoveFinalizer(FINALIZER.into()))
                .await?;
            return Ok(Action::AwaitChange);
        }
        // Discover by persisted parent/generation, so a restart after creation but
        // before the parent status update adopts the existing job.
        let Some(job) = jobs.first() else {
            self.jobs
                .create(
                    SquareJob {
                        parent: uid,
                        parent_generation: resource.metadata.generation,
                        value: resource.spec.value,
                    },
                    None,
                )
                .await?;
            return Ok(Action::RequeueNow);
        };
        if jobs.len() != 1 {
            return Err(StoreError::Invalid(format!(
                "multiple jobs for parent {uid} generation {}",
                resource.metadata.generation
            )));
        }
        resource.status.data = match job.status.data {
            JobPhase::Complete { result } => {
                resource.status.observed_generation = resource.metadata.generation;
                RequestPhase::Complete {
                    job: job.metadata.uid,
                    result,
                }
            }
            _ => RequestPhase::Working {
                job: job.metadata.uid,
            },
        };
        store
            .mutate(uid, revision, Mutation::Status(resource.status))
            .await?;
        Ok(Action::AwaitChange)
    }
}

pub struct JobController {
    pub work_delay: Duration,
}

#[async_trait]
impl Reconciler<SquareJob> for JobController {
    type Error = StoreError;

    async fn reconcile(
        &self,
        mut resource: Resource<SquareJob>,
        store: Arc<dyn Store<SquareJob>>,
    ) -> Result<Action, StoreError> {
        match resource.status.data {
            JobPhase::Pending => {
                let delay = chrono::TimeDelta::from_std(self.work_delay)
                    .map_err(|error| StoreError::Invalid(error.to_string()))?;
                let ready_at = Utc::now()
                    .checked_add_signed(delay)
                    .ok_or_else(|| StoreError::Invalid("job deadline out of range".into()))?;
                resource.status.data = JobPhase::Running { ready_at };
                store
                    .mutate(
                        resource.metadata.uid,
                        resource.metadata.revision,
                        Mutation::Status(resource.status),
                    )
                    .await?;
                Ok(Action::RequeueAfter(self.work_delay))
            }
            JobPhase::Running { ready_at } => {
                if let Ok(remaining) = (ready_at - Utc::now()).to_std() {
                    return Ok(Action::RequeueAfter(remaining));
                }
                let value = u64::from(resource.spec.value);
                resource.status.data = JobPhase::Complete {
                    result: value * value,
                };
                resource.status.observed_generation = resource.metadata.generation;
                store
                    .mutate(
                        resource.metadata.uid,
                        resource.metadata.revision,
                        Mutation::Status(resource.status),
                    )
                    .await?;
                Ok(Action::AwaitChange)
            }
            JobPhase::Complete { .. } => Ok(Action::AwaitChange),
        }
    }
}

pub async fn runtime(
    requests: Arc<dyn Store<SquareRequest>>,
    jobs: Arc<dyn Store<SquareJob>>,
    work_delay: Duration,
) -> Result<Runtime, RuntimeError> {
    let mut runtime = Runtime::new();
    // Watch references deliberately contain no application relationship fields.
    // This small example scans parents; no separate relationship cache is needed.
    runtime.register(
        Controller::new(
            "square-requests",
            requests,
            RequestController { jobs: jobs.clone() },
        )
        .watches_all(jobs.watch().await?),
    )?;
    runtime.register(Controller::new(
        "square-jobs",
        jobs,
        JobController { work_delay },
    ))?;
    Ok(runtime)
}
