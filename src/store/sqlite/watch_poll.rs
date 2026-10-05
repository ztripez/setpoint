//! One cross-connection version poll per open store, owned by its subscriptions.

use tokio::{sync::watch, task::AbortHandle, time::Instant};

use std::{sync::Arc, time::Duration};

use crate::{ResourceSpec, StoreError};

use super::SqliteStore;

pub(super) struct VersionPoll {
    pub(super) versions: watch::Receiver<Result<i64, Arc<StoreError>>>,
    task: AbortHandle,
}

impl Drop for VersionPoll {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl<S: ResourceSpec> SqliteStore<S> {
    pub(super) async fn version_poll(&self) -> Result<Arc<VersionPoll>, StoreError> {
        let mut slot = self.version_poll.lock().await;
        if let Some(poll) = slot.upgrade().filter(|poll| !poll.task.is_finished()) {
            return Ok(poll);
        }
        let version = self.data_version().await?;
        let (sender, versions) = watch::channel(Ok(version));
        let store = self.clone();
        let task = tokio::spawn(async move {
            let period = Duration::from_millis(250);
            let mut interval = tokio::time::interval_at(Instant::now() + period, period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut previous = version;
            loop {
                interval.tick().await;
                match store.data_version().await {
                    Ok(current) if current != previous => {
                        previous = current;
                        sender.send_modify(|state| *state = Ok(current));
                    }
                    Ok(_) => {}
                    Err(error) => {
                        sender.send_modify(|state| *state = Err(Arc::new(error)));
                        break;
                    }
                }
            }
        });
        let poll = Arc::new(VersionPoll {
            versions,
            task: task.abort_handle(),
        });
        // Only subscriptions own the driver. The task's store clone keeps a weak
        // reference, so dropping the last subscription cancels idle polling.
        *slot = Arc::downgrade(&poll);
        Ok(poll)
    }
}
