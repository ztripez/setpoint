// @locus component: setpoint.media

use std::sync::Arc;

use chrono::Utc;
use setpoint::{
    Action, Condition, ConditionStatus, Mutation, Reconciler, Resource, Store, async_trait,
};

use crate::{Error, ImportJob, ImportPhase, MediaItem, MediaStatus, files::LibraryFiles};

const FINALIZER: &str = "media/imports";

pub(crate) struct ItemController {
    pub jobs: Arc<dyn Store<ImportJob>>,
    pub files: LibraryFiles,
}

#[async_trait]
impl Reconciler<MediaItem> for ItemController {
    type Error = Error;

    async fn reconcile(
        &self,
        mut item: Resource<MediaItem>,
        store: Arc<dyn Store<MediaItem>>,
    ) -> Result<Action, Error> {
        let uid = item.metadata.uid;
        let revision = item.metadata.revision;
        let deleting = item.metadata.deletion_timestamp.is_some();
        if !deleting && !item.metadata.finalizers.contains(FINALIZER) {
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
            .filter(|job| job.spec.item == uid)
            .collect();
        if let Some(old) = jobs.iter().find(|job| {
            deleting
                || job.spec.generation != item.metadata.generation
                || job.metadata.deletion_timestamp.is_some()
        }) {
            let phase = match &old.status.data.last_error {
                Some(message) => MediaStatus::Blocked {
                    job: old.metadata.uid,
                    message: message.clone(),
                },
                None => MediaStatus::Cleaning {
                    job: old.metadata.uid,
                },
            };
            self.record(&mut item, store.as_ref(), phase).await?;
            if old.metadata.deletion_timestamp.is_none() {
                self.jobs
                    .mutate(old.metadata.uid, old.metadata.revision, Mutation::Delete)
                    .await?;
                return Ok(Action::RequeueNow);
            }
            return Ok(Action::AwaitChange);
        }
        if deleting {
            store
                .mutate(uid, revision, Mutation::RemoveFinalizer(FINALIZER.into()))
                .await?;
            return Ok(Action::AwaitChange);
        }
        let Some(job) = jobs.first() else {
            self.jobs
                .create(
                    ImportJob {
                        item: uid,
                        generation: item.metadata.generation,
                        input: item.spec.clone(),
                    },
                    None,
                )
                .await?;
            return Ok(Action::RequeueNow);
        };
        if jobs.len() != 1 || job.spec.input != item.spec {
            return Err(Error::Invalid(format!(
                "inconsistent import jobs for item {uid}"
            )));
        }
        let phase = self.observation(job);
        self.record(&mut item, store.as_ref(), phase).await?;
        Ok(Action::AwaitChange)
    }
}

impl ItemController {
    async fn record(
        &self,
        item: &mut Resource<MediaItem>,
        store: &dyn Store<MediaItem>,
        phase: MediaStatus,
    ) -> Result<(), Error> {
        item.status.data = phase;
        let (ready, reason) = match &item.status.data {
            MediaStatus::Ready { .. } => {
                item.status.observed_generation = item.metadata.generation;
                (ConditionStatus::True, "Imported")
            }
            MediaStatus::Blocked { .. } => (ConditionStatus::False, "ImportFailed"),
            MediaStatus::Cleaning { .. } => (ConditionStatus::False, "Cleaning"),
            _ => (ConditionStatus::False, "Importing"),
        };
        item.status.set_condition(Condition {
            type_: "Ready".into(),
            status: ready,
            reason: Some(reason.into()),
            message: match &item.status.data {
                MediaStatus::Blocked { message, .. } => Some(message.clone()),
                _ => None,
            },
            observed_generation: Some(item.metadata.generation),
            last_transition_time: Utc::now(),
        });
        store
            .mutate(
                item.metadata.uid,
                item.metadata.revision,
                Mutation::Status(item.status.clone()),
            )
            .await?;
        Ok(())
    }
    fn observation(&self, job: &Resource<ImportJob>) -> MediaStatus {
        let uid = job.metadata.uid;
        if let Some(message) = &job.status.data.last_error {
            return MediaStatus::Blocked {
                job: uid,
                message: message.clone(),
            };
        }
        match &job.status.data.phase {
            ImportPhase::Pending => MediaStatus::Importing {
                job: uid,
                copied_bytes: 0,
            },
            ImportPhase::Copying { copied_bytes, .. } => MediaStatus::Importing {
                job: uid,
                copied_bytes: *copied_bytes,
            },
            ImportPhase::Ready { source } => MediaStatus::Ready {
                job: uid,
                path: self.files.destination(job),
                bytes: source.bytes,
            },
        }
    }
}
