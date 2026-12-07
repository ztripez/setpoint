//! @locus component: setpoint.store

//! `PostgreSQL` persistence for resources, schedules and event history.

#[cfg(feature = "sqlite")]
mod migration;
#[cfg(feature = "sqlite")]
pub use migration::MigrationSummary;

use std::{
    collections::{BTreeSet, HashMap},
    marker::PhantomData,
    time::Duration,
};

use async_trait::async_trait;
use futures::StreamExt;
use sqlx::{
    Connection, PgPool,
    postgres::{PgConnection, PgPoolOptions},
    query, query_scalar, raw_sql,
};

use super::{
    CommitResult, CommittedBatch, Mutation, RelatedBatch, Schedule, SpecWrite, Store, StoreError,
    Watch, WatchEvent, batch, mutation, related, validate_event, validate_kind, validate_schedule,
};
use crate::{Event, Resource, ResourceId, ResourceSpec};

/// A `PostgreSQL` database containing Setpoint's versioned schema and shared connection pool.
#[derive(Clone)]
pub struct PostgresDatabase {
    pool: PgPool,
}

/// A named, session-scoped `PostgreSQL` ownership lock. Dropping it closes the session.
pub struct PostgresOwnership {
    _connection: PgConnection,
}

impl PostgresDatabase {
    /// Connect to `PostgreSQL` and open or initialize the `setpoint` schema.
    ///
    /// The connection string follows `SQLx`'s `PostgreSQL` URL format, including its TLS options.
    /// # Errors
    /// Returns connection, database, or unsupported schema-version errors.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(5))
            .connect(url)
            .await?;
        let mut transaction = pool.begin().await?;
        query("SELECT pg_advisory_xact_lock(hashtextextended('setpoint/schema', 0))")
            .execute(&mut *transaction)
            .await?;
        raw_sql(
            "CREATE SCHEMA IF NOT EXISTS setpoint;
             CREATE TABLE IF NOT EXISTS setpoint.schema_version (
                 singleton BOOLEAN PRIMARY KEY CHECK (singleton), version INTEGER NOT NULL
             );",
        )
        .execute(&mut *transaction)
        .await?;
        let version: Option<i32> =
            query_scalar("SELECT version FROM setpoint.schema_version WHERE singleton")
                .fetch_optional(&mut *transaction)
                .await?;
        match version {
            None => {
                raw_sql(include_str!("postgres/schema.sql"))
                    .execute(&mut *transaction)
                    .await?;
                query("INSERT INTO setpoint.schema_version VALUES (TRUE, 1)")
                    .execute(&mut *transaction)
                    .await?;
            }
            Some(1) => {}
            Some(other) => {
                return Err(StoreError::Invalid(format!(
                    "unsupported Setpoint PostgreSQL schema version {other}"
                )));
            }
        }
        transaction.commit().await?;
        Ok(Self { pool })
    }

    /// Obtain a typed store which reads and writes this database's authoritative state.
    /// # Errors
    /// Returns an error if the resource kind is invalid.
    pub fn store<S: ResourceSpec>(&self) -> Result<PostgresStore<S>, StoreError> {
        validate_kind::<S>()?;
        Ok(PostgresStore {
            pool: self.pool.clone(),
            spec: PhantomData,
        })
    }

    /// Acquire a named owner slot scoped to this database using a dedicated session.
    ///
    /// A lost session releases the slot. Callers must still respect their own
    /// external-effect ownership policy.
    /// # Errors
    /// Returns an error if the slot is held or `PostgreSQL` is unavailable.
    pub async fn try_own(&self, name: &str) -> Result<PostgresOwnership, StoreError> {
        let mut connection = PgConnection::connect_with(&self.pool.connect_options()).await?;
        let owned: bool = query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, 0))")
            .bind(name)
            .fetch_one(&mut connection)
            .await?;
        if !owned {
            return Err(StoreError::Invalid(format!(
                "PostgreSQL ownership slot {name} is already held"
            )));
        }
        Ok(PostgresOwnership {
            _connection: connection,
        })
    }
}

/// A typed `PostgreSQL` store. Independent processes observe committed changes to the same kind.
#[derive(Clone)]
pub struct PostgresStore<S: ResourceSpec> {
    pool: PgPool,
    spec: PhantomData<S>,
}

// Serializing writes within a kind keeps its wakeup counter and history ordered
// with commit. Cross-kind transactions take the same locks in canonical order.
async fn lock_kind(connection: &mut PgConnection, kind: &str) -> Result<(), StoreError> {
    query("INSERT INTO setpoint.kind_versions(kind) VALUES ($1) ON CONFLICT DO NOTHING")
        .bind(kind)
        .execute(&mut *connection)
        .await?;
    query("SELECT version FROM setpoint.kind_versions WHERE kind = $1 FOR UPDATE")
        .bind(kind)
        .fetch_one(connection)
        .await?;
    Ok(())
}

async fn changed(connection: &mut PgConnection, kind: &str) -> Result<(), StoreError> {
    query("UPDATE setpoint.kind_versions SET version = version + 1 WHERE kind = $1")
        .bind(kind)
        .execute(connection)
        .await?;
    Ok(())
}

fn decode<S: serde::de::DeserializeOwned>(body: &str) -> Result<S, StoreError> {
    Ok(serde_json::from_str(body)?)
}

async fn write_body(
    connection: &mut PgConnection,
    kind: &str,
    uid: ResourceId,
    body: &str,
    created: bool,
) -> Result<(), StoreError> {
    let statement = if created {
        "INSERT INTO setpoint.resources(kind, uid, body) VALUES ($1, $2, $3)"
    } else {
        "UPDATE setpoint.resources SET body = $3 WHERE kind = $1 AND uid = $2"
    };
    query(statement)
        .bind(kind)
        .bind(uid.to_string())
        .bind(body)
        .execute(connection)
        .await?;
    Ok(())
}

async fn write_event(connection: &mut PgConnection, event: &Event) -> Result<(), StoreError> {
    query("INSERT INTO setpoint.events(uid, kind, resource_uid, body) VALUES ($1, $2, $3, $4)")
        .bind(event.uid.to_string())
        .bind(&event.resource.kind)
        .bind(event.resource.uid.to_string())
        .bind(serde_json::to_string(event)?)
        .execute(connection)
        .await?;
    Ok(())
}

async fn load_bodies(
    connection: &mut PgConnection,
    kind: &str,
    ids: impl Iterator<Item = ResourceId>,
) -> Result<HashMap<ResourceId, String>, StoreError> {
    let ids = ids.map(|uid| uid.to_string()).collect::<Vec<_>>();
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    sqlx::query_as::<_, (String, String)>(
        "SELECT uid, body FROM setpoint.resources WHERE kind = $1 AND uid = ANY($2)",
    )
    .bind(kind)
    .bind(ids)
    .fetch_all(connection)
    .await?
    .into_iter()
    .map(|(uid, body)| {
        let uid = uid.parse().map_err(|error| {
            StoreError::Invalid(format!("invalid stored resource identity: {error}"))
        })?;
        Ok((uid, body))
    })
    .collect()
}

fn prior(bodies: &HashMap<ResourceId, String>, uid: ResourceId) -> Result<&str, StoreError> {
    bodies
        .get(&uid)
        .map(String::as_str)
        .ok_or(StoreError::NotFound(uid))
}

impl<S: ResourceSpec> PostgresStore<S> {
    async fn version(&self) -> Result<i64, StoreError> {
        Ok(
            query_scalar("SELECT version FROM setpoint.kind_versions WHERE kind = $1")
                .bind(S::KIND)
                .fetch_optional(&self.pool)
                .await?
                .unwrap_or(0),
        )
    }

    async fn write_primary(
        connection: &mut PgConnection,
        writes: Vec<SpecWrite<S>>,
    ) -> Result<Vec<Resource<S>>, StoreError> {
        let bodies = load_bodies(
            connection,
            S::KIND,
            writes.iter().filter_map(SpecWrite::replacement),
        )
        .await?;
        let prepared = batch::prepare(writes, |uid| {
            Ok(serde_json::from_str(prior(&bodies, uid)?)?)
        })?;
        let mut resources = Vec::with_capacity(prepared.len());
        let mut modified = false;
        for (change, resource) in prepared {
            if change != batch::Change::Unchanged {
                write_body(
                    connection,
                    S::KIND,
                    resource.metadata.uid,
                    &serde_json::to_string(&resource)?,
                    change == batch::Change::Create,
                )
                .await?;
                modified = true;
            }
            resources.push(resource);
        }
        if modified {
            changed(connection, S::KIND).await?;
        }
        Ok(resources)
    }
}

async fn write_companions(
    connection: &mut PgConnection,
    batch: RelatedBatch,
) -> Result<CommittedBatch, StoreError> {
    let kind = batch.kind;
    let bodies = load_bodies(connection, kind, batch.replacements.iter().copied()).await?;
    let prepared = batch.prepare(&mut |uid| Ok(prior(&bodies, uid)?.to_owned()))?;
    let mut committed = Vec::with_capacity(prepared.resources.len());
    let mut modified = false;
    for resource in prepared.resources {
        if resource.change != batch::Change::Unchanged {
            write_body(
                connection,
                prepared.kind,
                resource.uid,
                &resource.body,
                resource.change == batch::Change::Create,
            )
            .await?;
            modified = true;
        }
        committed.push(resource.body);
    }
    if modified {
        changed(connection, prepared.kind).await?;
    }
    Ok(CommittedBatch {
        kind: prepared.kind,
        bodies: committed,
    })
}

#[async_trait]
impl<S: ResourceSpec> Store<S> for PostgresStore<S> {
    async fn get(&self, uid: ResourceId) -> Result<Option<Resource<S>>, StoreError> {
        query_scalar::<_, String>(
            "SELECT body FROM setpoint.resources WHERE kind = $1 AND uid = $2",
        )
        .bind(S::KIND)
        .bind(uid.to_string())
        .fetch_optional(&self.pool)
        .await?
        .as_deref()
        .map(decode)
        .transpose()
    }

    async fn list(&self) -> Result<Vec<Resource<S>>, StoreError> {
        query_scalar::<_, String>(
            "SELECT body FROM setpoint.resources WHERE kind = $1 ORDER BY uid",
        )
        .bind(S::KIND)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|body| decode(&body))
        .collect()
    }

    async fn create(&self, spec: S, name: Option<String>) -> Result<Resource<S>, StoreError> {
        let resource = Resource::new(spec, name);
        let mut transaction = self.pool.begin().await?;
        lock_kind(&mut transaction, S::KIND).await?;
        write_body(
            &mut transaction,
            S::KIND,
            resource.metadata.uid,
            &serde_json::to_string(&resource)?,
            true,
        )
        .await?;
        changed(&mut transaction, S::KIND).await?;
        transaction.commit().await?;
        Ok(resource)
    }

    async fn mutate(
        &self,
        uid: ResourceId,
        expected_revision: u64,
        change: Mutation<S>,
    ) -> Result<Option<Resource<S>>, StoreError> {
        let mut transaction = self.pool.begin().await?;
        lock_kind(&mut transaction, S::KIND).await?;
        let body = query_scalar::<_, String>(
            "SELECT body FROM setpoint.resources WHERE kind = $1 AND uid = $2",
        )
        .bind(S::KIND)
        .bind(uid.to_string())
        .fetch_optional(&mut *transaction)
        .await?
        .ok_or(StoreError::NotFound(uid))?;
        let before: Resource<S> = decode(&body)?;
        let revision = before.metadata.revision;
        let (after, event) = mutation::apply(before, expected_revision, change)?;
        match &after {
            Some(resource) if resource.metadata.revision != revision => {
                write_body(
                    &mut transaction,
                    S::KIND,
                    uid,
                    &serde_json::to_string(resource)?,
                    false,
                )
                .await?;
                changed(&mut transaction, S::KIND).await?;
            }
            None => {
                query("DELETE FROM setpoint.resources WHERE kind = $1 AND uid = $2")
                    .bind(S::KIND)
                    .bind(uid.to_string())
                    .execute(&mut *transaction)
                    .await?;
                changed(&mut transaction, S::KIND).await?;
            }
            Some(_) => {}
        }
        if let Some(event) = event {
            write_event(&mut transaction, &event).await?;
        }
        transaction.commit().await?;
        Ok(after)
    }

    async fn commit_specs(
        &self,
        writes: Vec<SpecWrite<S>>,
    ) -> Result<Vec<Resource<S>>, StoreError> {
        Ok(self.commit_related(writes, Vec::new()).await?.primary)
    }

    async fn commit_related(
        &self,
        writes: Vec<SpecWrite<S>>,
        related: Vec<RelatedBatch>,
    ) -> Result<CommitResult<S>, StoreError> {
        related::validate::<S>(writes.len(), &related)?;
        let kinds = related
            .iter()
            .map(|batch| batch.kind)
            .chain(std::iter::once(S::KIND))
            .collect::<BTreeSet<_>>();
        let mut transaction = self.pool.begin().await?;
        for kind in kinds {
            lock_kind(&mut transaction, kind).await?;
        }
        let primary = Self::write_primary(&mut transaction, writes).await?;
        let mut companions = Vec::with_capacity(related.len());
        for batch in related {
            companions.push(write_companions(&mut transaction, batch).await?);
        }
        transaction.commit().await?;
        Ok(CommitResult {
            primary,
            related: companions,
        })
    }

    async fn watch(&self) -> Result<Watch, StoreError> {
        let mut observed = self.version().await?;
        let store = self.clone();
        Ok(async_stream::try_stream! {
            yield WatchEvent::Resync;
            loop {
                tokio::time::sleep(Duration::from_millis(250)).await;
                let version = store.version().await?;
                if version != observed {
                    observed = version;
                    yield WatchEvent::Resync;
                }
            }
        }
        .boxed())
    }

    async fn emit(&self, event: Event) -> Result<(), StoreError> {
        validate_event::<S>(&event)?;
        let mut transaction = self.pool.begin().await?;
        lock_kind(&mut transaction, S::KIND).await?;
        write_event(&mut transaction, &event).await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn events(&self, uid: Option<ResourceId>) -> Result<Vec<Event>, StoreError> {
        query_scalar::<_, String>(
            "SELECT body FROM setpoint.events
             WHERE kind = $1 AND ($2::TEXT IS NULL OR resource_uid = $2) ORDER BY sequence",
        )
        .bind(S::KIND)
        .bind(uid.map(|id| id.to_string()))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|body| decode(&body))
        .collect()
    }

    async fn schedules(&self, controller: &str) -> Result<Vec<Schedule>, StoreError> {
        query_scalar::<_, String>(
            "SELECT body FROM setpoint.schedules WHERE kind = $1 AND controller = $2 ORDER BY uid",
        )
        .bind(S::KIND)
        .bind(controller)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|body| decode(&body))
        .collect()
    }

    async fn save_schedule(&self, controller: &str, schedule: Schedule) -> Result<(), StoreError> {
        validate_schedule(controller, &schedule)?;
        query(
            "INSERT INTO setpoint.schedules(kind, controller, uid, body)
             SELECT $1, $2, $3, $4 FROM setpoint.resources WHERE kind = $1 AND uid = $3 FOR KEY SHARE
             ON CONFLICT (kind, controller, uid) DO UPDATE SET body = excluded.body",
        )
        .bind(S::KIND)
        .bind(controller)
        .bind(schedule.uid.to_string())
        .bind(serde_json::to_string(&schedule)?)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn clear_schedule(&self, controller: &str, uid: ResourceId) -> Result<(), StoreError> {
        query("DELETE FROM setpoint.schedules WHERE kind = $1 AND controller = $2 AND uid = $3")
            .bind(S::KIND)
            .bind(controller)
            .bind(uid.to_string())
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
