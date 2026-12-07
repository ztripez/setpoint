//! @locus component: setpoint.store

use std::{
    collections::BTreeMap,
    marker::PhantomData,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use futures::StreamExt;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use tokio::sync::broadcast;

use super::{
    Mutation, Schedule, Store, StoreError, Watch, WatchEvent, mutation, validate_event,
    validate_kind, validate_schedule,
};
use crate::{Event, Resource, ResourceId, ResourceSpec};

const SCHEMA: &str = "
CREATE TABLE resources (
    kind TEXT NOT NULL, uid TEXT NOT NULL, body TEXT NOT NULL,
    PRIMARY KEY (kind, uid)
);
CREATE TABLE events (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    uid TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, resource_uid TEXT NOT NULL, body TEXT NOT NULL
);
CREATE INDEX events_subject ON events(kind, resource_uid, sequence);
CREATE TABLE schedules (
    kind TEXT NOT NULL, controller TEXT NOT NULL, uid TEXT NOT NULL, body TEXT NOT NULL,
    PRIMARY KEY (kind, controller, uid),
    FOREIGN KEY (kind, uid) REFERENCES resources(kind, uid) ON DELETE CASCADE
);
PRAGMA user_version = 1;
";

/// Durable `SQLite` store. Clones share a connection; separate opens also observe changes.
///
/// Uses WAL, foreign keys, FULL synchronous commits, a five-second busy timeout,
/// and immediate write transactions. All `SQLite` work runs in `spawn_blocking`.
/// Clones await connection admission asynchronously before dispatching a worker,
/// so requests queued behind one connection cannot exhaust the blocking pool.
/// A dedicated Setpoint database is required; unknown schema versions are rejected.
/// Cross-connection watches share one `data_version` poll every 250 ms per open
/// store (including clones). After a database change, it checks this kind's revisions
/// once; schedule, history and other-kind writes do not wake unchanged subscribers.
/// The poll stops when its last subscription is dropped.
/// Each watch emits `Resync` only when this kind's identities or revisions change.
/// Shared poll failures retain their source in [`StoreError::Watch`]. A derived
/// covering index supplies watch revisions without decoding application payloads.
/// Opening an existing schema-v1 database creates this index without rewriting resources.
/// Cancelling a write future does not cancel a started database operation. A commit
/// still publishes its local notification from the database worker.
#[derive(Clone)]
pub struct SqliteStore<S: ResourceSpec> {
    connection: Arc<Mutex<Connection>>,
    // Admission waits on async tasks; the connection mutex retains worker-panic poisoning.
    worker_admission: Arc<tokio::sync::Mutex<()>>,
    notifications: broadcast::Sender<WatchEvent>,
    version_poll: Arc<tokio::sync::Mutex<std::sync::Weak<watch_poll::VersionPoll>>>,
    spec: PhantomData<S>,
    #[cfg(test)]
    version_reads: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    revision_reads: Arc<std::sync::atomic::AtomicUsize>,
}

impl<S: ResourceSpec> SqliteStore<S> {
    /// Open or initialize a database without blocking an async worker thread.
    /// # Errors
    /// Returns invalid kinds, incompatible schemas, I/O, `SQLite`, or worker failures.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        validate_kind::<S>()?;
        let path = path.as_ref().to_owned();
        let connection = tokio::task::spawn_blocking(move || {
            let mut connection = Connection::open(path)?;
            connection.busy_timeout(Duration::from_secs(5))?;
            connection.execute_batch(
                "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;",
            )?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let version: u32 =
                transaction.query_row("PRAGMA user_version", [], |row| row.get(0))?;
            match version {
                0 => transaction.execute_batch(SCHEMA)?,
                1 => {}
                other => {
                    return Err(StoreError::Invalid(format!(
                        "unsupported Setpoint database schema version {other}"
                    )));
                }
            }
            // Derived acceleration only: body remains authoritative, including for older writers.
            transaction.execute_batch(
                "CREATE INDEX IF NOT EXISTS resources_watch_revision
                 ON resources(kind, uid, body -> '$.metadata.revision');",
            )?;
            transaction.commit()?;
            Ok::<_, StoreError>(connection)
        })
        .await??;
        let (notifications, _) = broadcast::channel(256);
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            worker_admission: Arc::new(tokio::sync::Mutex::new(())),
            notifications,
            version_poll: Arc::default(),
            spec: PhantomData,
            #[cfg(test)]
            version_reads: Arc::default(),
            #[cfg(test)]
            revision_reads: Arc::default(),
        })
    }

    async fn call<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let admission = Arc::clone(&self.worker_admission);
        let connection = Arc::clone(&self.connection);
        // A watch can remain unpolled while its controller awaits another store
        // operation. Drive admission independently so a granted FIFO waiter cannot
        // strand the connection behind that suspended watch future.
        tokio::spawn(async move {
            let admission = admission.lock_owned().await;
            tokio::task::spawn_blocking(move || {
                let _admission = admission;
                let mut guard = connection.lock().map_err(|_| StoreError::Poisoned)?;
                operation(&mut guard)
            })
            .await?
        })
        .await?
    }

    async fn data_version(&self) -> Result<i64, StoreError> {
        #[cfg(test)]
        self.version_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.call(|connection| {
            Ok(connection.query_row("PRAGMA data_version", [], |row| row.get(0))?)
        })
        .await
    }

    async fn resource_revisions(&self) -> Result<BTreeMap<ResourceId, u64>, StoreError> {
        #[cfg(test)]
        self.revision_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.call(|connection| {
            let mut statement = connection.prepare_cached(
                "SELECT uid, body -> '$.metadata.revision'
                 FROM resources INDEXED BY resources_watch_revision
                 WHERE kind = ?1 ORDER BY uid",
            )?;
            statement
                .query_map([S::KIND], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .map(|row| {
                    let (uid, revision) = row?;
                    let uid = uid.parse().map_err(|error| {
                        StoreError::Invalid(format!("invalid stored resource identity: {error}"))
                    })?;
                    Ok((uid, serde_json::from_str(&revision)?))
                })
                .collect()
        })
        .await
    }

    async fn resource_revision(&self, uid: ResourceId) -> Result<Option<u64>, StoreError> {
        self.call(move |connection| {
            let revision: Option<String> = connection
                .prepare_cached(
                    "SELECT body -> '$.metadata.revision'
                 FROM resources INDEXED BY resources_watch_revision
                 WHERE kind = ?1 AND uid = ?2",
                )?
                .query_row(params![S::KIND, uid.to_string()], |row| row.get(0))
                .optional()?;
            revision
                .map(|value| serde_json::from_str(&value).map_err(StoreError::from))
                .transpose()
        })
        .await
    }

    // A local notification already wakes its consumers. Acknowledge only its
    // resource so concurrent changes to other resources still produce a resync.
    async fn acknowledge_notification(
        &self,
        event: &WatchEvent,
        revisions: &mut BTreeMap<ResourceId, u64>,
    ) -> Result<(), StoreError> {
        match event {
            WatchEvent::Added(reference)
            | WatchEvent::Modified(reference)
            | WatchEvent::Deleted(reference) => {
                if let Some(revision) = self.resource_revision(reference.uid).await? {
                    revisions.insert(reference.uid, revision);
                } else {
                    revisions.remove(&reference.uid);
                }
            }
            WatchEvent::Resync => *revisions = self.resource_revisions().await?,
        }
        Ok(())
    }

    fn notify(notifications: &broadcast::Sender<WatchEvent>, event: WatchEvent) {
        if notifications.send(event).is_err() {
            tracing::trace!(kind = S::KIND, "mutation committed without active watchers");
        }
    }
}

fn read<S: ResourceSpec>(
    connection: &Connection,
    uid: ResourceId,
) -> Result<Option<Resource<S>>, StoreError> {
    let body: Option<String> = connection
        .query_row(
            "SELECT body FROM resources WHERE kind = ?1 AND uid = ?2",
            params![S::KIND, uid.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    body.map(|body| serde_json::from_str(&body).map_err(StoreError::from))
        .transpose()
}

#[async_trait]
impl<S: ResourceSpec> Store<S> for SqliteStore<S> {
    async fn get(&self, uid: ResourceId) -> Result<Option<Resource<S>>, StoreError> {
        self.call(move |connection| read::<S>(connection, uid))
            .await
    }

    async fn list(&self) -> Result<Vec<Resource<S>>, StoreError> {
        self.call(|connection| {
            let mut statement =
                connection.prepare("SELECT body FROM resources WHERE kind = ?1 ORDER BY uid")?;
            statement
                .query_map([S::KIND], |row| row.get::<_, String>(0))?
                .map(|body| Ok(serde_json::from_str(&body?)?))
                .collect()
        })
        .await
    }

    async fn create(&self, spec: S, name: Option<String>) -> Result<Resource<S>, StoreError> {
        let notifications = self.notifications.clone();
        self.call(move |connection| {
            let resource = Resource::new(spec, name);
            connection.execute(
                "INSERT INTO resources(kind, uid, body) VALUES (?1, ?2, ?3)",
                params![
                    S::KIND,
                    resource.metadata.uid.to_string(),
                    serde_json::to_string(&resource)?
                ],
            )?;
            Self::notify(&notifications, WatchEvent::Added(resource.reference()));
            Ok(resource)
        })
        .await
    }

    async fn mutate(
        &self,
        uid: ResourceId,
        expected_revision: u64,
        change: Mutation<S>,
    ) -> Result<Option<Resource<S>>, StoreError> {
        let notifications = self.notifications.clone();
        self.call(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let before = read::<S>(&transaction, uid)?.ok_or(StoreError::NotFound(uid))?;
            let revision = before.metadata.revision;
            let reference = before.reference();
            let (after, history) = mutation::apply(before, expected_revision, change)?;
            let event = match &after {
                Some(resource) if resource.metadata.revision != revision => {
                    transaction.execute(
                        "UPDATE resources SET body = ?3 WHERE kind = ?1 AND uid = ?2",
                        params![S::KIND, uid.to_string(), serde_json::to_string(resource)?],
                    )?;
                    Some(WatchEvent::Modified(reference))
                }
                None => {
                    transaction.execute(
                        "DELETE FROM resources WHERE kind = ?1 AND uid = ?2",
                        params![S::KIND, uid.to_string()],
                    )?;
                    Some(WatchEvent::Deleted(reference))
                }
                Some(_) => None,
            };
            if let Some(history) = history {
                insert_event(&transaction, &history)?;
            }
            transaction.commit()?;
            if let Some(event) = event {
                Self::notify(&notifications, event);
            }
            Ok(after)
        })
        .await
    }

    async fn commit_specs(
        &self,
        writes: Vec<super::SpecWrite<S>>,
    ) -> Result<Vec<Resource<S>>, StoreError> {
        Ok(self.commit_related(writes, Vec::new()).await?.primary)
    }

    async fn commit_related(
        &self,
        writes: Vec<super::SpecWrite<S>>,
        related: Vec<super::RelatedBatch>,
    ) -> Result<super::CommitResult<S>, StoreError> {
        super::related::validate::<S>(writes.len(), &related)?;
        let notifications = self.notifications.clone();
        self.call(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let prepared = super::batch::prepare(writes, |uid| {
                read::<S>(&transaction, uid)?.ok_or(StoreError::NotFound(uid))
            })?;
            let companions = related
                .into_iter()
                .map(|batch| {
                    let kind = batch.kind;
                    batch.prepare(&mut |uid| {
                        transaction
                            .query_row(
                                "SELECT body FROM resources WHERE kind=?1 AND uid=?2",
                                params![kind, uid.to_string()],
                                |row| row.get(0),
                            )
                            .optional()?
                            .ok_or(StoreError::NotFound(uid))
                    })
                })
                .collect::<Result<Vec<_>, StoreError>>()?;
            let mut resources = Vec::with_capacity(prepared.len());
            for (change, resource) in prepared {
                let sql = if change == super::batch::Change::Create {
                    "INSERT INTO resources(kind,uid,body) VALUES (?1,?2,?3)"
                } else {
                    "UPDATE resources SET body=?3 WHERE kind=?1 AND uid=?2"
                };
                transaction.execute(
                    sql,
                    params![
                        S::KIND,
                        resource.metadata.uid.to_string(),
                        serde_json::to_string(&resource)?
                    ],
                )?;
                resources.push(resource);
            }
            let mut related = Vec::with_capacity(companions.len());
            for batch in companions {
                let mut bodies = Vec::with_capacity(batch.resources.len());
                for resource in batch.resources {
                    let sql = if resource.change == super::batch::Change::Create {
                        "INSERT INTO resources(kind,uid,body) VALUES (?1,?2,?3)"
                    } else {
                        "UPDATE resources SET body=?3 WHERE kind=?1 AND uid=?2"
                    };
                    transaction.execute(
                        sql,
                        params![batch.kind, resource.uid.to_string(), resource.body],
                    )?;
                    bodies.push(resource.body);
                }
                related.push(super::CommittedBatch {
                    kind: batch.kind,
                    bodies,
                });
            }
            transaction.commit()?;
            Self::notify(&notifications, WatchEvent::Resync);
            Ok(super::CommitResult {
                primary: resources,
                related,
            })
        })
        .await
    }

    async fn watch(&self) -> Result<Watch, StoreError> {
        let mut receiver = self.notifications.subscribe();
        let poll = self.version_poll().await?;
        let mut versions = poll.versions.clone();
        versions
            .borrow_and_update()
            .clone()
            .map_err(StoreError::Watch)?;
        let mut revisions = self.resource_revisions().await?;
        let store = self.clone();
        Ok(async_stream::stream! {
            yield Ok(WatchEvent::Resync);
            // Keep polling alive even while this consumer is temporarily unpolled.
            let _poll = poll;
            loop {
                tokio::select! {
                    event = receiver.recv() => match event {
                        Ok(event) => {
                            if let Err(error) = store.acknowledge_notification(&event, &mut revisions).await {
                                yield Err(error);
                                break;
                            }
                            yield Ok(event);
                        },
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            match store.resource_revisions().await {
                                Ok(current) => revisions = current,
                                Err(error) => { yield Err(error); break; }
                            }
                            yield Ok(WatchEvent::Resync);
                        },
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    changed = versions.changed() => {
                        if changed.is_err() {
                            yield Err(StoreError::Invalid("database version poll stopped unexpectedly".into()));
                            break;
                        }
                        let current = versions.borrow_and_update().clone();
                        if let Err(error) = current {
                            yield Err(StoreError::Watch(error));
                            break;
                        }
                        match store.resource_revisions().await {
                            Ok(current) if current != revisions => {
                                revisions = current;
                                yield Ok(WatchEvent::Resync);
                            },
                            Ok(_) => {},
                            Err(error) => { yield Err(error); break; }
                        }
                    }
                }
            }
        }.boxed())
    }

    async fn emit(&self, event: Event) -> Result<(), StoreError> {
        validate_event::<S>(&event)?;
        self.call(move |connection| insert_event(connection, &event))
            .await
    }

    async fn events(&self, uid: Option<ResourceId>) -> Result<Vec<Event>, StoreError> {
        self.call(move |connection| {
            let mut statement = connection.prepare("SELECT body FROM events WHERE kind = ?1 AND (?2 IS NULL OR resource_uid = ?2) ORDER BY sequence")?;
            statement.query_map(params![S::KIND, uid.map(|id| id.to_string())], |row| row.get::<_, String>(0))?
                .map(|body| Ok(serde_json::from_str(&body?)?)).collect()
        }).await
    }

    async fn schedules(&self, controller: &str) -> Result<Vec<Schedule>, StoreError> {
        let controller = controller.to_owned();
        self.call(move |connection| {
            let mut statement = connection.prepare(
                "SELECT body FROM schedules WHERE kind = ?1 AND controller = ?2 ORDER BY uid",
            )?;
            statement
                .query_map(params![S::KIND, controller], |row| row.get::<_, String>(0))?
                .map(|body| Ok(serde_json::from_str(&body?)?))
                .collect()
        })
        .await
    }

    async fn save_schedule(&self, controller: &str, schedule: Schedule) -> Result<(), StoreError> {
        validate_schedule(controller, &schedule)?;
        let controller = controller.to_owned();
        self.call(move |connection| {
            connection.execute("INSERT INTO schedules(kind, controller, uid, body)
                SELECT ?1, ?2, ?3, ?4 WHERE EXISTS (SELECT 1 FROM resources WHERE kind = ?1 AND uid = ?3)
                ON CONFLICT(kind, controller, uid) DO UPDATE SET body = excluded.body",
                params![S::KIND, controller, schedule.uid.to_string(), serde_json::to_string(&schedule)?])?;
            Ok(())
        }).await
    }

    async fn clear_schedule(&self, controller: &str, uid: ResourceId) -> Result<(), StoreError> {
        let controller = controller.to_owned();
        self.call(move |connection| {
            connection.execute(
                "DELETE FROM schedules WHERE kind = ?1 AND controller = ?2 AND uid = ?3",
                params![S::KIND, controller, uid.to_string()],
            )?;
            Ok(())
        })
        .await
    }
}

fn insert_event(connection: &Connection, event: &Event) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO events(uid, kind, resource_uid, body) VALUES (?1, ?2, ?3, ?4)",
        params![
            event.uid.to_string(),
            event.resource.kind,
            event.resource.uid.to_string(),
            serde_json::to_string(event)?
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod watch_tests;

mod watch_poll;
