//! Cancellation and database write failures must preserve observable committed state.
#![cfg(feature = "sqlite")]

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use anyhow::Context;
use futures::StreamExt;
use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};
use setpoint::{Mutation, ResourceSpec, SqliteStore, Store, StoreError, WatchEvent};
use tokio::sync::Notify;

#[derive(Debug)]
struct SerializationGate {
    entered: Notify,
    release: Mutex<mpsc::Receiver<()>>,
}

#[derive(Clone, Debug, Deserialize)]
struct Value {
    number: u32,
    #[serde(skip)]
    gate: Option<Arc<SerializationGate>>,
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        self.number == other.number
    }
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if let Some(gate) = &self.gate {
            gate.entered.notify_one();
            // This runs on SQLite's blocking worker, after the async caller has
            // started the operation. Bound the gate so a failed test cannot hang.
            gate.release
                .lock()
                .map_err(serde::ser::Error::custom)?
                .recv_timeout(Duration::from_secs(5))
                .map_err(serde::ser::Error::custom)?;
        }
        let mut state = serializer.serialize_struct("Value", 1)?;
        state.serialize_field("number", &self.number)?;
        state.end()
    }
}

impl ResourceSpec for Value {
    const KIND: &'static str = "Value";
    type Status = ();
}

enum Write {
    Create,
    Update,
}

async fn cancelled_write_notifies(operation: Write) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(SqliteStore::<Value>::open(dir.path().join("state.sqlite")).await?);
    let original = match operation {
        Write::Create => None,
        Write::Update => Some(
            store
                .create(
                    Value {
                        number: 1,
                        gate: None,
                    },
                    None,
                )
                .await?,
        ),
    };
    let mut watch = store.watch().await?;
    assert_eq!(
        watch.next().await.context("initial event")??,
        WatchEvent::Resync
    );
    let (release, receiver) = mpsc::channel();
    let gate = Arc::new(SerializationGate {
        entered: Notify::new(),
        release: Mutex::new(receiver),
    });
    let spec = Value {
        number: 2,
        gate: Some(gate.clone()),
    };
    let writer = store.clone();
    let operation = tokio::spawn(async move {
        match original {
            Some(resource) => {
                writer
                    .mutate(
                        resource.metadata.uid,
                        resource.metadata.revision,
                        Mutation::Spec(spec),
                    )
                    .await
            }
            None => writer.create(spec, None).await.map(Some),
        }
    });
    tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()).await?;
    operation.abort();
    assert!(matches!(operation.await, Err(error) if error.is_cancelled()));
    release.send(())?;
    // This read uses the same connection and waits for the committing worker.
    let resource = store
        .list()
        .await?
        .into_iter()
        .next()
        .context("committed resource")?;
    assert_eq!(resource.spec.number, 2);
    let event = tokio::time::timeout(Duration::from_millis(200), watch.next())
        .await
        .context("committed write lost its wakeup after caller cancellation")?
        .context("watch closed")??;
    assert!(
        matches!(event, WatchEvent::Added(reference) | WatchEvent::Modified(reference) if reference == resource.reference())
    );
    Ok(())
}

#[tokio::test]
async fn cancelled_sqlite_create_still_notifies_watchers() -> anyhow::Result<()> {
    cancelled_write_notifies(Write::Create).await
}

#[tokio::test]
async fn cancelled_sqlite_mutation_still_notifies_watchers() -> anyhow::Result<()> {
    cancelled_write_notifies(Write::Update).await
}

#[tokio::test]
async fn rejected_sqlite_update_rolls_back_without_a_notification() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let store = SqliteStore::<Value>::open(&path).await?;
    let original = store
        .create(
            Value {
                number: 1,
                gate: None,
            },
            None,
        )
        .await?;
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        rusqlite::Connection::open(path)?.execute_batch("CREATE TRIGGER reject_update BEFORE UPDATE ON resources BEGIN SELECT RAISE(ABORT, 'injected write failure'); END;")?;
        Ok(())
    }).await??;
    let mut watch = store.watch().await?;
    watch.next().await.context("initial resync")??;
    let result = store
        .mutate(
            original.metadata.uid,
            1,
            Mutation::Spec(Value {
                number: 2,
                gate: None,
            }),
        )
        .await;
    assert!(matches!(result, Err(StoreError::Sqlite(_))));
    assert_eq!(store.get(original.metadata.uid).await?, Some(original));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), watch.next())
            .await
            .is_err()
    );
    Ok(())
}

#[test]
fn queued_connection_reads_do_not_starve_unrelated_database_work() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let dir = tempfile::tempdir()?;
        let busy = Arc::new(SqliteStore::<Value>::open(dir.path().join("busy.sqlite")).await?);
        let independent = SqliteStore::<Value>::open(dir.path().join("independent.sqlite")).await?;
        let (release, receiver) = mpsc::channel();
        let gate = Arc::new(SerializationGate {
            entered: Notify::new(),
            release: Mutex::new(receiver),
        });
        let writer = busy.clone();
        let spec = Value {
            number: 1,
            gate: Some(gate.clone()),
        };
        let write = tokio::spawn(async move { writer.create(spec, None).await });
        tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()).await?;
        // Poll each future to its first suspension: all requests are queued while
        // the first worker holds this connection, without relying on task timing.
        let mut reads: Vec<_> = (0..32).map(|_| Box::pin(busy.list())).collect();
        for read in &mut reads {
            assert!(futures::poll!(read.as_mut()).is_pending());
        }
        let outcome = tokio::time::timeout(Duration::from_millis(500), independent.list()).await;
        // Always release the held worker before reporting a failed assertion.
        release.send(())?;
        write.await??;
        // Suspended read futures must not strand FIFO admission ahead of a later
        // call, as happens when a controller temporarily stops polling a watch.
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), busy.list())
                .await??
                .len(),
            1
        );
        for read in reads {
            assert_eq!(read.await?.len(), 1);
        }
        assert_eq!(
            outcome
                .context("queued readers exhausted the blocking pool")??
                .len(),
            0
        );
        Ok(())
    })
}
