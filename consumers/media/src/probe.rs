// @locus component: setpoint.media

use std::{path::PathBuf, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use setpoint::{
    Action, Mutation, Reconciler, Resource, ResourceId, ResourceSpec, Store, async_trait,
};

use crate::{
    Error, Ffprobe, ImportJob, ImportPhase, MediaItem, MediaMetadata, MediaStatus, SourceStamp,
    files::{LibraryFiles, stamp},
};

const POLL: Duration = Duration::from_secs(1);

/// A durable request to keep local metadata current for one media item.
///
/// Multiple requests for the same item are independent. A request is removed when
/// its item is deleted; it never owns the imported file or modifies the source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaProbe {
    /// Item whose current, completely imported file should be inspected.
    pub item: ResourceId,
}

impl ResourceSpec for MediaProbe {
    const KIND: &'static str = "media/Probe";
    type Status = ProbeStatus;
}

/// Identity of the imported file to which a metadata observation applies.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeInput {
    /// Desired item generation observed by the import.
    pub item_generation: u64,
    /// Import job owning the file.
    pub import_job: ResourceId,
    /// Absolute path of the published file.
    pub path: PathBuf,
    /// File length and modification time before probing; not a content digest.
    pub file: SourceStamp,
}

/// Probe progress and diagnostics, independent of whether file import succeeded.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum ProbeStatus {
    /// No inspection has been attempted.
    #[default]
    Pending,
    /// The requested generation is not currently available for inspection.
    Waiting,
    /// A bounded read-only subprocess is inspecting this input; restart repeats it.
    Running {
        /// Input selected for inspection.
        input: ProbeInput,
    },
    /// Metadata for an input validated again after the subprocess exited.
    Ready {
        /// Identity and file stamp of the inspected input.
        input: ProbeInput,
        /// Container, stream, embedded-tag, and provider-version observations.
        metadata: MediaMetadata,
    },
    /// A provider or input failure; retry follows Setpoint's default backoff.
    Blocked {
        /// Diagnostic from the failed inspection.
        message: String,
    },
}

pub(crate) struct ProbeController {
    pub items: Arc<dyn Store<MediaItem>>,
    pub jobs: Arc<dyn Store<ImportJob>>,
    pub files: LibraryFiles,
    pub provider: Ffprobe,
}

#[derive(PartialEq, Eq)]
enum Candidate {
    Gone,
    Waiting,
    Available(ProbeInput),
}

#[async_trait]
impl Reconciler<MediaProbe> for ProbeController {
    type Error = Error;

    async fn reconcile(
        &self,
        mut request: Resource<MediaProbe>,
        store: Arc<dyn Store<MediaProbe>>,
    ) -> Result<Action, Error> {
        let input = match self.candidate(request.spec.item).await {
            Ok(Candidate::Available(input)) => input,
            Ok(other) => return settle(&mut request, store.as_ref(), other).await,
            Err(error) => return blocked(&mut request, store.as_ref(), error).await,
        };
        if matches!(&request.status.data, ProbeStatus::Ready { input: previous, .. } if previous == &input)
        {
            return Ok(Action::RequeueAfter(POLL));
        }
        // Retain the last failure during retries. Flipping Blocked -> Running ->
        // Blocked on every failure would wake ourselves and defeat retry backoff.
        if !matches!(request.status.data, ProbeStatus::Blocked { .. }) {
            save(
                &mut request,
                store.as_ref(),
                ProbeStatus::Running {
                    input: input.clone(),
                },
            )
            .await?;
        }
        let result = self.provider.inspect(&input.path).await;
        // Even provider failure can refer to an obsolete file. Check current intent
        // and the published file again before advertising either success or failure.
        match self.candidate(request.spec.item).await {
            Ok(Candidate::Available(current)) if current == input => {}
            Ok(other) => return settle(&mut request, store.as_ref(), other).await,
            Err(error) => return blocked(&mut request, store.as_ref(), error).await,
        }
        match result {
            Ok(metadata) => {
                request.status.observed_generation = request.metadata.generation;
                save(
                    &mut request,
                    store.as_ref(),
                    ProbeStatus::Ready { input, metadata },
                )
                .await?;
                Ok(Action::RequeueAfter(POLL))
            }
            Err(error) => blocked(&mut request, store.as_ref(), error.into()).await,
        }
    }
}

impl ProbeController {
    async fn candidate(&self, uid: ResourceId) -> Result<Candidate, Error> {
        let Some(item) = self.items.get(uid).await? else {
            return Ok(Candidate::Gone);
        };
        if item.metadata.deletion_timestamp.is_some() {
            return Ok(Candidate::Gone);
        }
        let MediaStatus::Ready { job, .. } = item.status.data else {
            return Ok(Candidate::Waiting);
        };
        if item.status.observed_generation != item.metadata.generation {
            return Ok(Candidate::Waiting);
        }
        let Some(job) = self.jobs.get(job).await? else {
            return Ok(Candidate::Waiting);
        };
        if job.metadata.deletion_timestamp.is_some()
            || job.spec.item != uid
            || job.spec.generation != item.metadata.generation
            || job.spec.input != item.spec
            || job.status.data.last_error.is_some()
        {
            return Ok(Candidate::Waiting);
        }
        let ImportPhase::Ready { source } = &job.status.data.phase else {
            return Ok(Candidate::Waiting);
        };
        let path = self.files.destination(&job);
        let file = stamp(&tokio::fs::symlink_metadata(&path).await?)?;
        if file.bytes != source.bytes {
            return Ok(Candidate::Waiting);
        }
        Ok(Candidate::Available(ProbeInput {
            item_generation: item.metadata.generation,
            import_job: job.metadata.uid,
            path,
            file,
        }))
    }
}

async fn save(
    request: &mut Resource<MediaProbe>,
    store: &dyn Store<MediaProbe>,
    phase: ProbeStatus,
) -> Result<(), Error> {
    request.status.data = phase;
    *request = store
        .mutate(
            request.metadata.uid,
            request.metadata.revision,
            Mutation::Status(request.status.clone()),
        )
        .await?
        .ok_or_else(|| Error::Invalid("probe status mutation deleted the request".into()))?;
    Ok(())
}

async fn settle(
    request: &mut Resource<MediaProbe>,
    store: &dyn Store<MediaProbe>,
    candidate: Candidate,
) -> Result<Action, Error> {
    if candidate == Candidate::Gone {
        store
            .mutate(
                request.metadata.uid,
                request.metadata.revision,
                Mutation::Delete,
            )
            .await?;
        return Ok(Action::AwaitChange);
    }
    save(request, store, ProbeStatus::Waiting).await?;
    Ok(Action::RequeueAfter(POLL))
}

async fn blocked(
    request: &mut Resource<MediaProbe>,
    store: &dyn Store<MediaProbe>,
    error: Error,
) -> Result<Action, Error> {
    if matches!(error, Error::Store(_) | Error::Runtime(_)) {
        return Err(error);
    }
    save(
        request,
        store,
        ProbeStatus::Blocked {
            message: error.to_string(),
        },
    )
    .await?;
    Err(error)
}
