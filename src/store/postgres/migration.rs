//! @locus component: setpoint.store

//! Offline, one-way transfer of a Setpoint SQLite snapshot to `PostgreSQL`.

use std::path::Path;

use rusqlite::{Connection, OpenFlags};
use sqlx::{query, query_as, query_scalar};

use super::{PostgresDatabase, StoreError};

type ResourceRow = (String, String, String);
type EventRow = (i64, String, String, String, String);
type ScheduleRow = (String, String, String, String);

#[derive(PartialEq, Eq)]
struct Snapshot {
    resources: Vec<ResourceRow>,
    events: Vec<EventRow>,
    schedules: Vec<ScheduleRow>,
}

/// Counts of the rows verified and committed in a SQLite import.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MigrationSummary {
    /// Resources copied across all registered and unregistered kinds.
    pub resources: usize,
    /// Historical events copied, including events for deleted resources.
    pub events: usize,
    /// Retry schedules copied for existing resources.
    pub schedules: usize,
}

impl PostgresDatabase {
    /// Import a stopped SQLite database into an empty `PostgreSQL` Setpoint schema.
    ///
    /// The source is opened read-only. Stop the source and destination hosts
    /// before importing. A complete row comparison precedes the destination commit.
    /// # Errors
    /// Returns SQLite, `PostgreSQL`, schema-version, or verification errors. On
    /// failure before commit the destination resource, event and schedule rows roll back.
    pub async fn migrate_sqlite(
        &self,
        source: impl AsRef<Path>,
    ) -> Result<MigrationSummary, StoreError> {
        let path = source.as_ref().to_owned();
        let snapshot = tokio::task::spawn_blocking(move || read_sqlite(&path)).await??;
        let mut transaction = self.pool.begin().await?;
        // This order follows the writer transaction: kind, resources, then history or schedules.
        query("LOCK TABLE setpoint.kind_versions, setpoint.resources, setpoint.events, setpoint.schedules IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *transaction)
            .await?;
        let populated: bool = query_scalar(
            "SELECT EXISTS(SELECT 1 FROM setpoint.resources)
                 OR EXISTS(SELECT 1 FROM setpoint.events)
                 OR EXISTS(SELECT 1 FROM setpoint.schedules)
                 OR EXISTS(SELECT 1 FROM setpoint.kind_versions)",
        )
        .fetch_one(&mut *transaction)
        .await?;
        if populated {
            return Err(StoreError::Invalid(
                "migration destination must be an empty Setpoint schema".into(),
            ));
        }
        for (kind, uid, body) in &snapshot.resources {
            query("INSERT INTO setpoint.resources VALUES ($1, $2, $3)")
                .bind(kind)
                .bind(uid)
                .bind(body)
                .execute(&mut *transaction)
                .await?;
        }
        for (sequence, uid, kind, resource, body) in &snapshot.events {
            query("INSERT INTO setpoint.events VALUES ($1, $2, $3, $4, $5)")
                .bind(sequence)
                .bind(uid)
                .bind(kind)
                .bind(resource)
                .bind(body)
                .execute(&mut *transaction)
                .await?;
        }
        for (kind, controller, uid, body) in &snapshot.schedules {
            query("INSERT INTO setpoint.schedules VALUES ($1, $2, $3, $4)")
                .bind(kind)
                .bind(controller)
                .bind(uid)
                .bind(body)
                .execute(&mut *transaction)
                .await?;
        }
        let imported = Snapshot {
            resources: query_as(
                "SELECT kind, uid, body FROM setpoint.resources ORDER BY kind COLLATE \"C\", uid COLLATE \"C\"",
            )
            .fetch_all(&mut *transaction)
            .await?,
            events: query_as(
                "SELECT sequence, uid, kind, resource_uid, body FROM setpoint.events ORDER BY sequence",
            )
            .fetch_all(&mut *transaction)
            .await?,
            schedules: query_as(
                "SELECT kind, controller, uid, body FROM setpoint.schedules
                 ORDER BY kind COLLATE \"C\", controller COLLATE \"C\", uid COLLATE \"C\"",
            )
            .fetch_all(&mut *transaction)
            .await?,
        };
        if imported != snapshot {
            return Err(StoreError::Invalid(
                "imported rows differ from SQLite snapshot".into(),
            ));
        }
        // The INSERTs preserve the original event sequence IDs. The next normal
        // INSERT must allocate an ID greater than the last imported row.
        if let Some((sequence, ..)) = snapshot.events.last() {
            query("SELECT setval(pg_get_serial_sequence('setpoint.events', 'sequence'), $1)")
                .bind(sequence)
                .execute(&mut *transaction)
                .await?;
        }
        query("INSERT INTO setpoint.kind_versions(kind, version) SELECT DISTINCT kind, 1 FROM setpoint.resources")
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(MigrationSummary {
            resources: snapshot.resources.len(),
            events: snapshot.events.len(),
            schedules: snapshot.schedules.len(),
        })
    }
}

fn read_sqlite(path: &Path) -> Result<Snapshot, StoreError> {
    let mut connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let transaction = connection.transaction()?;
    let version: u32 = transaction.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if version != 1 {
        return Err(StoreError::Invalid(format!(
            "unsupported SQLite snapshot schema version {version}"
        )));
    }
    let snapshot = Snapshot {
        resources: transaction
            .prepare("SELECT kind, uid, body FROM resources ORDER BY kind, uid")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<Result<_, _>>()?,
        events: transaction
            .prepare(
                "SELECT sequence, uid, kind, resource_uid, body FROM events ORDER BY sequence",
            )?
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })?
            .collect::<Result<_, _>>()?,
        schedules: transaction
            .prepare(
                "SELECT kind, controller, uid, body FROM schedules ORDER BY kind, controller, uid",
            )?
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect::<Result<_, _>>()?,
    };
    Ok(snapshot)
}
