// @locus component: setpoint.publication
// @locus depends: setpoint.api
// @locus depends: setpoint.filesystem

//! Non-replacing publication lifecycle over host-owned journals and explicit authority.
//! The host retains policy and schema ownership; the default controller never replaces files.
//! Explicit retained replacement transactions are available separately.
pub mod replacement;
use setpoint::{
    Action, Mutation, Reconciler, Resource, ResourceId, ResourceSpec, Store, StoreError,
    async_trait,
};
use setpoint_filesystem::{FileSource, FileStamp, transfer};
use std::{path::PathBuf, sync::Arc, time::Duration};

/// Temporary projection of a canonical journal, not another persisted state model.
pub enum Phase {
    /// Host-selected bounded staging work (copy, link or clone).
    Staging,
    /// Complete staging awaiting verification and authorization.
    Publishing {
        /// Frozen staging observation.
        output: FileStamp,
        /// Complete staging digest.
        sha256: String,
    },
    /// Published bytes retained independently of the source.
    Ready {
        /// Expected published observation.
        output: FileStamp,
    },
}
/// Frozen paths resolved from the host's canonical journal.
pub struct Paths {
    /// Authorized source observation.
    pub source: FileSource,
    /// Resource-owned private staging name.
    pub staging: PathBuf,
    /// Explicit new destination; never replacement authority.
    pub destination: PathBuf,
}
/// Result of revalidating step authority, including prerequisite directory progress.
pub enum Approval<W> {
    /// Inputs changed; do not perform a filesystem step.
    Requeue,
    /// Host advanced a prerequisite and needs its new journal persisted first.
    Checkpoint(W),
    /// Current evidence permits the next bounded step.
    Proceed,
}
/// Host-owned journal mapping, policy checks and domain handoffs.
///
/// All callbacks are required. Implementations must reject replacement journals,
/// retain frozen intent, and never treat matching bytes as permission to overwrite.
#[async_trait]
pub trait Adapter<S: ResourceSpec>: Send + Sync {
    /// Canonical persisted host work record.
    type Work: Clone + Send + Sync;
    /// Host error vocabulary, preserving store and filesystem failures.
    type Error: std::error::Error + Send + Sync + From<StoreError> + From<transfer::Error> + 'static;
    /// Construct a visible precondition failure.
    fn invalid(message: &str) -> Self::Error;
    /// Borrow the canonical work, without creating another store.
    fn work(resource: &Resource<S>) -> Option<&Self::Work>;
    /// Project the journal's current phase; reject unsupported/replacement states.
    /// # Errors
    /// Returns invalid or unsupported journal errors.
    fn phase(work: &Self::Work) -> Result<Phase, Self::Error>;
    /// Resolve already-frozen paths.
    /// # Errors
    /// Returns malformed or unauthorized path mappings.
    fn paths(work: &Self::Work, uid: ResourceId) -> Result<Paths, Self::Error>;
    /// Mark the canonical journal ready after verified commitment or recovery.
    fn committed(work: &mut Self::Work, output: FileStamp, sha256: String);
    /// Whether an acknowledged cancellation prohibits further work.
    fn cancelled(resource: &Resource<S>) -> bool;
    /// Reject edits to frozen intent before starting more work.
    /// # Errors
    /// Returns an intent mismatch.
    fn validate_intent(resource: &Resource<S>, work: &Self::Work) -> Result<(), Self::Error>;
    /// Freeze authorized inputs and persist initial work, after finalizer registration.
    /// # Errors
    /// Returns authority, path, input or checkpoint failures.
    async fn prepare(
        &self,
        resource: &mut Resource<S>,
        store: &dyn Store<S>,
    ) -> Result<Action, Self::Error>;
    /// Revalidate inputs/cancellation and progress prerequisites before a bounded filesystem step.
    /// # Errors
    /// Returns revoked authority, changed inputs or prerequisite failures.
    async fn authorize(
        &self,
        resource: &Resource<S>,
        work: &Self::Work,
        store: &dyn Store<S>,
    ) -> Result<Approval<Self::Work>, Self::Error>;
    /// Perform one authorized staging step; never publish the destination here.
    /// # Errors
    /// Returns staging failures, without discarding the caller's last checkpoint.
    async fn stage(&self, resource: &Resource<S>, work: &mut Self::Work)
    -> Result<(), Self::Error>;
    /// Recheck domain guards and dependencies after potentially expensive digest verification.
    /// # Errors
    /// Returns revoked authority or input failures; false requests reevaluation.
    async fn authorize_commit(
        &self,
        resource: &Resource<S>,
        work: &Self::Work,
        store: &dyn Store<S>,
    ) -> Result<bool, Self::Error>;
    /// Validate trusted parent directories and any recorded directory receipts.
    /// # Errors
    /// Rejects symlinks, changed parents and inaccessible paths.
    async fn parents(&self, work: &Self::Work) -> Result<(), Self::Error>;
    /// Remove only proven private staging; preserve published and foreign files.
    /// # Errors
    /// Returns ownership or cleanup failures; the controller retains the finalizer.
    async fn cleanup(&self, work: &Self::Work, uid: ResourceId) -> Result<(), Self::Error>;
    /// Settle host cancellation only after committed-link recovery.
    /// # Errors
    /// Returns cancellation cleanup/checkpoint failures. True stops reconciliation.
    async fn settle(
        &self,
        resource: &mut Resource<S>,
        store: &dyn Store<S>,
    ) -> Result<bool, Self::Error>;
    /// Ensure host-owned independent output records for an already committed file.
    /// # Errors
    /// Returns observation/handoff failures without overwriting the file.
    async fn ready(&self, resource: &mut Resource<S>, work: &Self::Work)
    -> Result<(), Self::Error>;
    /// Persist canonical work and status/history using the resource's expected revision.
    /// # Errors
    /// Returns revision conflicts and storage failures.
    async fn checkpoint(
        &self,
        resource: &mut Resource<S>,
        store: &dyn Store<S>,
        work: Self::Work,
    ) -> Result<(), Self::Error>;
}

/// New-destination lifecycle; policy, journal mapping and cleanup authority are injected.
pub struct PublicationController<A> {
    /// Application-owned adapter. No permissive default is provided.
    pub adapter: A,
    /// Existing staging finalizer identity, supplied by the host.
    pub finalizer: &'static str,
    /// Authored verification cadence after publication.
    pub poll: Duration,
}
impl<A> PublicationController<A> {
    async fn verify<S: ResourceSpec>(
        &self,
        work: &A::Work,
        paths: &Paths,
        output: &FileStamp,
        sha256: &str,
    ) -> Result<(), A::Error>
    where
        A: Adapter<S>,
    {
        self.adapter.parents(work).await?;
        if transfer::file_stamp(&paths.staging).await? != *output
            || transfer::digest(&paths.staging)
                .await
                .map_err(transfer::Error::from)?
                != sha256
        {
            return Err(A::invalid(
                "publication staging no longer matches its checkpoint",
            ));
        }
        Ok(())
    }
    async fn recover<S: ResourceSpec>(
        &self,
        resource: &mut Resource<S>,
        store: &dyn Store<S>,
    ) -> Result<(), A::Error>
    where
        A: Adapter<S>,
    {
        let Some(mut work) = A::work(resource).cloned() else {
            return Ok(());
        };
        let Phase::Publishing { output, sha256 } = A::phase(&work)? else {
            return Ok(());
        };
        let paths = A::paths(&work, resource.metadata.uid)?;
        if transfer::exists(&paths.destination)
            .await
            .map_err(transfer::Error::from)?
        {
            self.adapter.parents(&work).await?;
            if transfer::same_file(&paths.staging, &paths.destination).await? {
                self.verify::<S>(&work, &paths, &output, &sha256).await?;
                A::committed(&mut work, output, sha256);
                self.adapter.checkpoint(resource, store, work).await?;
            }
        }
        Ok(())
    }
}
impl<A> PublicationController<A> {
    /// Reconcile while retaining the latest resource envelope for host-owned failure diagnostics.
    /// # Errors
    /// Returns authorization, evidence, filesystem and optimistic checkpoint failures.
    pub async fn reconcile_resource<S: ResourceSpec>(
        &self,
        resource: &mut Resource<S>,
        store: &dyn Store<S>,
    ) -> Result<Action, A::Error>
    where
        A: Adapter<S>,
    {
        let uid = resource.metadata.uid;
        if resource.metadata.deletion_timestamp.is_some() {
            if resource.metadata.finalizers.contains(self.finalizer) {
                self.recover::<S>(resource, store).await?;
                if let Some(work) = A::work(resource) {
                    self.adapter.cleanup(work, uid).await?;
                }
                store
                    .mutate(
                        uid,
                        resource.metadata.revision,
                        Mutation::RemoveFinalizer(self.finalizer.into()),
                    )
                    .await?;
            }
            return Ok(Action::AwaitChange);
        }
        if !resource.metadata.finalizers.contains(self.finalizer) {
            store
                .mutate(
                    uid,
                    resource.metadata.revision,
                    Mutation::AddFinalizer(self.finalizer.into()),
                )
                .await?;
            return Ok(Action::RequeueNow);
        }
        if A::cancelled(resource) {
            return Ok(Action::AwaitChange);
        }
        // A later pause or intent edit cannot revoke an already committed exact staging link.
        self.recover::<S>(resource, store).await?;
        if self.adapter.settle(resource, store).await? {
            return Ok(Action::AwaitChange);
        }
        let Some(mut work) = A::work(resource).cloned() else {
            return self.adapter.prepare(resource, store).await;
        };
        A::validate_intent(resource, &work)?;
        let paths = A::paths(&work, uid)?;
        if let Phase::Ready { output } = A::phase(&work)? {
            self.adapter.parents(&work).await?;
            if transfer::file_stamp(&paths.destination).await? != output {
                return Err(A::invalid(
                    "published library file changed; automatic overwrite is forbidden",
                ));
            }
            self.adapter.cleanup(&work, uid).await?;
            self.adapter.ready(resource, &work).await?;
            self.adapter.checkpoint(resource, store, work).await?;
            return Ok(Action::RequeueAfter(self.poll));
        }
        match self.adapter.authorize(resource, &work, store).await? {
            Approval::Requeue => return Ok(Action::RequeueNow),
            Approval::Checkpoint(work) => {
                self.adapter.checkpoint(resource, store, work).await?;
                return Ok(Action::RequeueNow);
            }
            Approval::Proceed => {}
        }
        match A::phase(&work)? {
            Phase::Staging => self.adapter.stage(resource, &mut work).await?,
            Phase::Publishing { output, sha256 } => {
                if transfer::file_stamp(&paths.source.path).await? != paths.source.stamp {
                    return Err(A::invalid("source changed before publication"));
                }
                self.verify::<S>(&work, &paths, &output, &sha256).await?;
                if !self
                    .adapter
                    .authorize_commit(resource, &work, store)
                    .await?
                {
                    return Ok(Action::RequeueNow);
                }
                let latest = store.get(uid).await?;
                if latest.is_none_or(|latest| {
                    latest.metadata.deletion_timestamp.is_some()
                        || latest.metadata.generation != resource.metadata.generation
                        || latest.metadata.revision != resource.metadata.revision
                }) {
                    return Ok(Action::RequeueNow);
                }
                if transfer::file_stamp(&paths.source.path).await? != paths.source.stamp {
                    return Err(A::invalid("source changed during publication verification"));
                }
                self.adapter.parents(&work).await?;
                transfer::publish_new(&paths.staging, &paths.destination, &output).await?;
                A::committed(&mut work, output, sha256);
            }
            Phase::Ready { .. } => {
                return Err(A::invalid(
                    "authorization unexpectedly changed publication phase",
                ));
            }
        }
        self.adapter.checkpoint(resource, store, work).await?;
        Ok(Action::RequeueNow)
    }
}
#[async_trait]
impl<S, A> Reconciler<S> for PublicationController<A>
where
    S: ResourceSpec,
    A: Adapter<S> + 'static,
{
    type Error = A::Error;
    async fn reconcile(
        &self,
        mut resource: Resource<S>,
        store: Arc<dyn Store<S>>,
    ) -> Result<Action, Self::Error> {
        self.reconcile_resource(&mut resource, store.as_ref()).await
    }
}
