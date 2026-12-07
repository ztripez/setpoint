// @locus component: setpoint.storage_migration
// @locus depends: setpoint.api

//! One-time offline transfer of a Setpoint SQLite database to `PostgreSQL`.

use std::{env, io, path::PathBuf};

use setpoint::PostgresDatabase;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments: Vec<_> = env::args_os().skip(1).map(PathBuf::from).collect();
    let [source, url_file] = arguments.as_slice() else {
        return Err(
            io::Error::other("usage: setpoint-migrate SQLITE_SNAPSHOT POSTGRES_URL_FILE").into(),
        );
    };
    let url = std::fs::read_to_string(url_file)?;
    let summary = PostgresDatabase::connect(url.trim())
        .await?
        .migrate_sqlite(source)
        .await?;
    println!(
        "Migrated and verified {} resources, {} events, and {} schedules",
        summary.resources, summary.events, summary.schedules
    );
    Ok(())
}
