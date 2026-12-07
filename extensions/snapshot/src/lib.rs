// @locus component: setpoint.snapshot
// @locus depends: setpoint.api
// @locus depends: setpoint.content

//! Optional snapshot reconciliation over application-owned payloads and persisted schemas.
//! Provider cooldowns are observations; operational failures use Setpoint's runtime retry policy.
use chrono::{DateTime, Utc};
use setpoint::{Action, ConditionStatus, Resource, ResourceSpec, Store, StoreError};
use std::{future::Future, time::Duration};

/// Borrow-free scheduling projection of the application's canonical status, never a stored copy.
#[derive(Clone, Copy, Debug)]
pub struct Observation {
    /// Generation represented by the retained successful payload.
    pub generation: Option<u64>,
    /// Last successful complete fetch.
    pub fetched_at: Option<DateTime<Utc>>,
    /// Persisted provider retry deadline, if this resource supports one.
    pub retry_at: Option<DateTime<Utc>>,
    /// Whether the latest fetch failed, even when a previous payload remains available.
    pub failed: bool,
}

/// Application mapping between its existing status schema and snapshot transitions.
pub trait Snapshot: ResourceSpec {
    /// Complete provider result; partial fetches must return an error instead.
    type Payload: Send;
    /// Read scheduling evidence from canonical status.
    fn observation(status: &Self::Status) -> Observation;
    /// Authored refresh cadence; absence means refresh only for a changed generation or failure.
    fn interval(&self) -> Option<Duration>;
    /// Replace the successful payload, recording its generation and fetch time and clearing failure.
    fn refreshed(&self, payload: Self::Payload, generation: u64, at: DateTime<Utc>)
    -> Self::Status;
    /// Record a visible failure while preserving the previous payload, generation and fetch time.
    /// Persist `retry_at` when the resource supports durable provider cooldowns.
    fn failed(status: &mut Self::Status, message: String, retry_at: DateTime<Utc>);
}

/// Application-owned retry policy and stable history attribution; no defaults are invented.
pub struct Policy {
    /// Delay following a classified provider failure, distinct from runtime error backoff.
    pub retry_delay: Duration,
    /// Stable history source retained across implementation moves.
    pub event_source: &'static str,
    /// Application-owned reason for the Ready condition.
    pub reason: &'static str,
}

/// Convert a persisted deadline to a runtime action without starting a separate timer.
#[must_use]
pub fn until(due: DateTime<Utc>, now: DateTime<Utc>) -> Action {
    match (due - now).to_std() {
        Ok(delay) if !delay.is_zero() => Action::RequeueAfter(delay),
        _ => Action::RequeueNow,
    }
}
fn deadline(at: DateTime<Utc>, delay: Duration) -> Result<DateTime<Utc>, StoreError> {
    chrono::Duration::from_std(delay)
        .ok()
        .and_then(|delay| at.checked_add_signed(delay))
        .ok_or_else(|| StoreError::Invalid("snapshot deadline overflow".into()))
}
/// Derive the next refresh from persisted success evidence and an authored cadence.
/// # Errors
/// Returns an invalid deadline error if the supplied duration or sum exceeds the clock range.
pub fn next(
    fetched_at: Option<DateTime<Utc>>,
    interval: Option<Duration>,
    now: DateTime<Utc>,
) -> Result<Action, StoreError> {
    let Some(interval) = interval else {
        return Ok(Action::AwaitChange);
    };
    let Some(at) = fetched_at else {
        return Ok(Action::RequeueNow);
    };
    Ok(until(deadline(at, interval)?, now))
}

/// Refresh one snapshot if due, retaining last-good data on classified provider failures.
///
/// `fetch` is invoked only when due. A new spec generation bypasses an older cooldown.
/// `classify` returns a visible provider failure or `None` to propagate an operational error.
/// Status/history use optimistic revision checks; stale completions cannot overwrite newer intent.
/// # Errors
/// Propagates unclassified fetch errors, deadline overflow, revision conflicts and storage failures.
pub async fn reconcile<S, F, Fut, E>(
    mut resource: Resource<S>,
    store: &dyn Store<S>,
    policy: &Policy,
    fetch: F,
    classify: fn(&E) -> Option<String>,
) -> Result<Action, E>
where
    S: Snapshot,
    F: FnOnce(S) -> Fut + Send,
    Fut: Future<Output = Result<S::Payload, E>> + Send,
    E: From<StoreError>,
{
    let now = Utc::now();
    if resource.metadata.deletion_timestamp.is_some() {
        return Ok(Action::AwaitChange);
    }
    let observed = S::observation(&resource.status.data);
    if resource.status.observed_generation == resource.metadata.generation
        && let Some(retry_at) = observed.retry_at
        && retry_at > now
    {
        return Ok(until(retry_at, now));
    }
    let interval = resource.spec.interval();
    if observed.generation == Some(resource.metadata.generation) && !observed.failed {
        let action = next(observed.fetched_at, interval, now)?;
        if !matches!(action, Action::RequeueNow) {
            return Ok(action);
        }
    }
    let (status, ready, message, action) = match fetch(resource.spec.clone()).await {
        Ok(payload) => {
            let at = Utc::now();
            let action = next(Some(at), interval, at)?;
            (
                resource
                    .spec
                    .refreshed(payload, resource.metadata.generation, at),
                ConditionStatus::True,
                None,
                action,
            )
        }
        Err(error) => {
            let Some(message) = classify(&error) else {
                return Err(error);
            };
            let retry_at = deadline(Utc::now(), policy.retry_delay)?;
            let mut status = resource.status.data.clone();
            S::failed(&mut status, message.clone(), retry_at);
            (
                status,
                ConditionStatus::False,
                Some(message),
                Action::RequeueAfter(policy.retry_delay),
            )
        }
    };
    setpoint_content::status::save(
        &mut resource,
        store,
        policy.event_source,
        status,
        ready,
        policy.reason,
        message,
    )
    .await?;
    Ok(action)
}
