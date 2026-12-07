// @locus component: setpoint.media

use std::{io::SeekFrom, sync::Arc, time::Duration};

use setpoint::{Action, Event, Mutation, Reconciler, Resource, Store, async_trait};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

use crate::{
    Error, ImportJob, ImportPhase, SourceStamp,
    files::{LibraryFiles, regular_file_size, stamp},
};

const FINALIZER: &str = "media/import-files";
pub(crate) const CHUNK_BYTES: usize = 1024 * 1024;
const POLL: Duration = Duration::from_secs(1);

pub(crate) struct ImportController {
    pub files: LibraryFiles,
}

#[async_trait]
impl Reconciler<ImportJob> for ImportController {
    type Error = Error;

    async fn reconcile(
        &self,
        mut job: Resource<ImportJob>,
        store: Arc<dyn Store<ImportJob>>,
    ) -> Result<Action, Error> {
        match self.step(job.clone(), store.clone()).await {
            Ok(action) => Ok(action),
            Err(error @ (Error::Io(_) | Error::Invalid(_))) => {
                job.status.data.last_error = Some(error.to_string());
                store
                    .mutate(
                        job.metadata.uid,
                        job.metadata.revision,
                        Mutation::Status(job.status),
                    )
                    .await?;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }
}

impl ImportController {
    async fn step(
        &self,
        mut job: Resource<ImportJob>,
        store: Arc<dyn Store<ImportJob>>,
    ) -> Result<Action, Error> {
        let uid = job.metadata.uid;
        let revision = job.metadata.revision;
        if job.metadata.deletion_timestamp.is_some() {
            if job.metadata.finalizers.contains(FINALIZER) {
                self.files.cleanup(&job).await?;
                store
                    .mutate(uid, revision, Mutation::RemoveFinalizer(FINALIZER.into()))
                    .await?;
            }
            return Ok(Action::AwaitChange);
        }
        if !job.metadata.finalizers.contains(FINALIZER) {
            store
                .mutate(uid, revision, Mutation::AddFinalizer(FINALIZER.into()))
                .await?;
            return Ok(Action::RequeueNow);
        }
        // Revalidate persisted input, including any source replaced since submission.
        self.files
            .input(&job.spec.input.source, job.spec.input.file_name.clone())
            .await?;
        self.files.prepare(&job).await?;
        let mut input = fs::File::open(&job.spec.input.source).await?;
        let current = stamp(&input.metadata().await?)?;
        let next = match job.status.data.phase.clone() {
            ImportPhase::Pending => ImportPhase::Copying {
                source: current,
                copied_bytes: 0,
            },
            ImportPhase::Copying {
                source,
                copied_bytes,
            } if source == current => self.copy(&job, &mut input, source, copied_bytes).await?,
            ImportPhase::Ready { source }
                if source == current
                    && regular_file_size(&self.files.destination(&job)).await?
                        == Some(source.bytes) =>
            {
                ImportPhase::Ready { source }
            }
            _ => ImportPhase::Pending,
        };
        let newly_ready = matches!(next, ImportPhase::Ready { .. })
            && !matches!(job.status.data.phase, ImportPhase::Ready { .. });
        let ready = matches!(next, ImportPhase::Ready { .. });
        job.status.data.phase = next;
        job.status.data.last_error = None;
        if ready {
            job.status.observed_generation = job.metadata.generation;
        }
        let reference = job.reference();
        store
            .mutate(uid, revision, Mutation::Status(job.status))
            .await?;
        if newly_ready {
            store
                .emit(Event::new(
                    reference,
                    "media-imports",
                    "Imported",
                    "Published complete local import",
                ))
                .await?;
        }
        Ok(if ready {
            Action::RequeueAfter(POLL)
        } else {
            Action::RequeueNow
        })
    }

    async fn copy(
        &self,
        job: &Resource<ImportJob>,
        input: &mut fs::File,
        source: SourceStamp,
        copied_bytes: u64,
    ) -> Result<ImportPhase, Error> {
        if copied_bytes > source.bytes {
            return Err(Error::Invalid(
                "copy checkpoint exceeds source length".into(),
            ));
        }
        let partial = self.files.partial(job.metadata.uid);
        let length = regular_file_size(&partial).await?;
        if copied_bytes > 0 && length.is_none_or(|length| length < copied_bytes) {
            // This includes a rename before its status checkpoint. Recopy: an
            // existing destination could belong to an older source of equal size.
            return Ok(ImportPhase::Pending);
        }
        let mut output = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&partial)
            .await?;
        // Discard bytes written after the last durable checkpoint before resuming.
        output.set_len(copied_bytes).await?;
        if copied_bytes == source.bytes {
            output.sync_all().await?;
            drop(output);
            fs::rename(partial, self.files.destination(job)).await?;
            return Ok(ImportPhase::Ready { source });
        }
        let count = usize::try_from((source.bytes - copied_bytes).min(CHUNK_BYTES as u64))
            .map_err(|error| Error::Invalid(error.to_string()))?;
        let mut buffer = vec![0; count];
        input.seek(SeekFrom::Start(copied_bytes)).await?;
        input.read_exact(&mut buffer).await?;
        if stamp(&input.metadata().await?)? != source {
            return Ok(ImportPhase::Pending);
        }
        output.seek(SeekFrom::Start(copied_bytes)).await?;
        output.write_all(&buffer).await?;
        output.sync_data().await?;
        Ok(ImportPhase::Copying {
            source,
            copied_bytes: copied_bytes + count as u64,
        })
    }
}
