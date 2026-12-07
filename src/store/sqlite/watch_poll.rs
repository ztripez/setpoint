//! @locus component: setpoint.store

//! Shared database polling; only changes to this kind's resources wake subscribers.

use tokio::{
    sync::{broadcast, watch},
    task::AbortHandle,
    time::Instant,
};

use std::{sync::Arc, time::Duration};

use crate::{ResourceSpec, StoreError, WatchEvent};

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
        let mut local = self.notifications.subscribe();
        let version = self.data_version().await?;
        let mut revisions = self.resource_revisions().await?;
        let (sender, versions) = watch::channel(Ok(version));
        let store = self.clone();
        let task = tokio::spawn(async move {
            let period = Duration::from_millis(250);
            let mut interval = tokio::time::interval_at(Instant::now() + period, period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut previous = version;
            loop {
                interval.tick().await;
                // data_version includes schedules, history and every other kind.
                // Check this kind once before waking its individual subscribers.
                let observation = async {
                    let current = store.data_version().await?;
                    if current == previous {
                        return Ok(None);
                    }
                    // Consume local notifications after the version read but before
                    // the projection. Later local writes remain buffered for the
                    // next scan, including a create deleted externally before it.
                    let locally_changed = take_local_changes(&mut local)?;
                    store
                        .resource_revisions()
                        .await
                        .map(|revisions| Some((current, revisions, locally_changed)))
                }
                .await;
                match observation {
                    Ok(Some((current, observed, locally_changed))) => {
                        previous = current;
                        if locally_changed || observed != revisions {
                            revisions = observed;
                            sender.send_modify(|state| *state = Ok(current));
                        }
                    }
                    Ok(None) => {}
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

// Local commits do not advance this connection's data_version. Retain evidence
// that subscribers could have seen a local intermediate state even when an
// external deletion restores the previous shared revision map.
fn take_local_changes(receiver: &mut broadcast::Receiver<WatchEvent>) -> Result<bool, StoreError> {
    let mut changed = false;
    loop {
        match receiver.try_recv() {
            Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) => changed = true,
            Err(broadcast::error::TryRecvError::Empty) => return Ok(changed),
            Err(broadcast::error::TryRecvError::Closed) => {
                return Err(StoreError::Invalid(
                    "local database notifications closed during polling".into(),
                ));
            }
        }
    }
}
