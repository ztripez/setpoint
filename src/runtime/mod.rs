//! @locus component: setpoint.runtime
//! @locus depends: setpoint.model
//! @locus depends: setpoint.store

//! Controllers, delayed deduplicated work, error policy, and coordinated shutdown.

mod controller;
mod observed_store;
mod queue;

use std::{collections::HashSet, error::Error, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures::future::BoxFuture;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{Resource, ResourceSpec, Store, StoreError};

pub use controller::{Controller, ControllerConfig};

/// Scheduling intent after one reconciliation attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Wait for state or dependency changes, or the next startup rescan.
    AwaitChange,
    /// Reconcile after a delay unless a change requests it earlier.
    RequeueAfter(Duration),
    /// Schedule another pass without recursive execution.
    RequeueNow,
}

/// Capped exponential retry delays, with no hidden random jitter.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    initial: Duration,
    maximum: Duration,
}

impl Backoff {
    /// Configure a positive initial delay and an upper bound at least as large.
    /// # Errors
    /// Returns an error for zero or reversed bounds.
    pub fn new(initial: Duration, maximum: Duration) -> Result<Self, RuntimeError> {
        if initial.is_zero() || maximum < initial {
            return Err(RuntimeError::Invalid(
                "backoff requires 0 < initial <= maximum".into(),
            ));
        }
        Ok(Self { initial, maximum })
    }

    /// Return the delay for a consecutive failure count (one means first failure).
    pub fn action(self, failures: u32) -> Action {
        let mut delay = self.initial;
        for _ in 1..failures {
            delay = delay.saturating_mul(2).min(self.maximum);
            if delay == self.maximum {
                break;
            }
        }
        Action::RequeueAfter(delay)
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            initial: Duration::from_secs(1),
            maximum: Duration::from_mins(1),
        }
    }
}

/// Application logic for one resource kind. Store other application context in `self`.
///
/// Calls must be restartable and semantically idempotent. Persist progress before
/// external side effects when cleanup must survive cancellation. Register a finalizer
/// before acquiring an external resource; remove it only after cleanup succeeds.
#[async_trait]
pub trait Reconciler<S: ResourceSpec>: Send + Sync + 'static {
    /// Application error, kept separate from store/runtime failures.
    type Error: Error + Send + Sync + 'static;

    /// Reconcile a fresh authoritative snapshot and return scheduling intent.
    ///
    /// Own status mutations through this supplied store are acknowledged by the
    /// pass and do not wake it again. Return an explicit requeue action if needed.
    /// Spec/lifecycle changes and writes through other handles still cause work.
    /// # Errors
    /// Application errors invoke `error_policy`; they never implicitly mutate spec.
    async fn reconcile(
        &self,
        resource: Resource<S>,
        store: Arc<dyn Store<S>>,
    ) -> Result<Action, Self::Error>;

    /// Decide how to retry an application error. The default is exponential backoff.
    /// Return `AwaitChange` to stop automatic retries until another trigger arrives.
    fn error_policy(&self, _resource: &Resource<S>, _error: &Self::Error, failures: u32) -> Action {
        Backoff::default().action(failures)
    }
}

/// Failures that prevent the runtime from continuing safely.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    /// Configuration or a scheduling duration is invalid.
    #[error("invalid runtime configuration: {0}")]
    Invalid(String),
    /// Authoritative storage could not be read or written.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// A controller or reconciliation task panicked or was unexpectedly cancelled.
    #[error("controller task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
    /// A notification source ended while its controller was active.
    #[error("watch closed for controller {0}")]
    WatchClosed(String),
    /// Registration would run two controllers with the same identity.
    #[error("duplicate controller name: {0}")]
    DuplicateController(String),
}

type Registered =
    Box<dyn FnOnce(CancellationToken) -> BoxFuture<'static, Result<(), RuntimeError>> + Send>;

/// One logical runtime with named controllers and coordinated graceful shutdown.
///
/// Duplicate names are rejected in this runtime. Applications must not start another
/// logical runtime for the same controller/store; distributed leases are not provided.
#[derive(Default)]
pub struct Runtime {
    names: HashSet<String>,
    controllers: Vec<Registered>,
}

impl Runtime {
    /// Create an empty runtime.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a typed controller while preserving heterogeneous resource kinds.
    /// # Errors
    /// Rejects duplicate controller names and invalid controller configuration.
    pub fn register<S: ResourceSpec, R: Reconciler<S>>(
        &mut self,
        controller: Controller<S, R>,
    ) -> Result<(), RuntimeError> {
        controller.validate()?;
        if !self.names.insert(controller.name.clone()) {
            return Err(RuntimeError::DuplicateController(controller.name));
        }
        self.controllers
            .push(Box::new(move |shutdown| Box::pin(controller.run(shutdown))));
        Ok(())
    }

    /// Run until cancellation. Stop accepting work, drain active reconciliations,
    /// and persist their scheduling results before returning.
    ///
    /// Infrastructure failure stops all controllers and is returned to the caller.
    /// Dropping this future aborts tasks; state and durable schedules enable recovery.
    /// A reconciler that never returns also prevents graceful shutdown from finishing.
    /// # Errors
    /// Returns the first store, watch, task, or scheduling failure after draining peers.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), RuntimeError> {
        let stop = shutdown.child_token();
        let mut tasks = JoinSet::new();
        for controller in self.controllers {
            tasks.spawn(controller(stop.clone()));
        }
        let mut failure = None;
        while let Some(result) = tasks.join_next().await {
            let result = result
                .map_err(RuntimeError::from)
                .and_then(std::convert::identity);
            if let Err(error) = result {
                tracing::error!(%error, "controller stopped; shutting down runtime");
                if failure.is_none() {
                    failure = Some(error);
                }
                stop.cancel();
            }
        }
        failure.map_or(Ok(()), Err)
    }
}
