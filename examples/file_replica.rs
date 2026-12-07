// @locus component: setpoint.examples

//! Persistent `FileReplica` demonstration; see README for the command sequence.

#[path = "support/replica.rs"]
mod replica;

use std::{path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, bail};
use replica::{FileReplica, ReplicaController, validate_paths};
use setpoint::{CancellationToken, Controller, Mutation, ResourceId, Runtime, SqliteStore, Store};

const USAGE: &str = "file_replica <database> create <absolute-source> <absolute-destination>\n\
    file_replica <database> set <uid> <absolute-source> <absolute-destination>\n\
    file_replica <database> delete <uid>\n\
    file_replica <database> show\n\
    file_replica <database> run";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = match std::env::var("RUST_LOG") {
        Ok(value) => tracing_subscriber::EnvFilter::try_new(value)?,
        Err(std::env::VarError::NotPresent) => tracing_subscriber::EnvFilter::new("setpoint=info"),
        Err(error) => return Err(error.into()),
    };
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 2 {
        bail!(USAGE);
    }
    let store = Arc::new(SqliteStore::<FileReplica>::open(&args[0]).await?);
    match args[1].as_str() {
        "create" if args.len() == 4 => {
            let spec = FileReplica {
                source: PathBuf::from(&args[2]),
                destination: PathBuf::from(&args[3]),
            };
            validate_paths(&spec)?;
            let resource = store.create(spec, None).await?;
            println!("{}", resource.metadata.uid);
        }
        "set" if args.len() == 5 => {
            let uid = ResourceId::parse_str(&args[2])?;
            let resource = store.get(uid).await?.context("resource does not exist")?;
            let spec = FileReplica {
                source: PathBuf::from(&args[3]),
                destination: PathBuf::from(&args[4]),
            };
            validate_paths(&spec)?;
            store
                .mutate(uid, resource.metadata.revision, Mutation::Spec(spec))
                .await?;
        }
        "delete" if args.len() == 3 => {
            let uid = ResourceId::parse_str(&args[2])?;
            let resource = store.get(uid).await?.context("resource does not exist")?;
            store
                .mutate(uid, resource.metadata.revision, Mutation::Delete)
                .await?;
        }
        "show" if args.len() == 2 => {
            println!("{}", serde_json::to_string_pretty(&store.list().await?)?);
        }
        "run" if args.len() == 2 => run(store).await?,
        _ => bail!(USAGE),
    }
    Ok(())
}

async fn run(store: Arc<SqliteStore<FileReplica>>) -> anyhow::Result<()> {
    let stop = CancellationToken::new();
    let mut runtime = Runtime::new();
    runtime.register(Controller::new(
        "file-replica",
        store,
        ReplicaController {
            poll_interval: Duration::from_secs(1),
        },
    ))?;
    let running = runtime.run(stop.clone());
    tokio::pin!(running);
    tokio::select! {
        result = &mut running => result?,
        result = tokio::signal::ctrl_c() => { result?; stop.cancel(); running.await?; },
    }
    Ok(())
}
