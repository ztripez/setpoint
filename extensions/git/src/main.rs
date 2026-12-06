// @locus component: setpoint.git

//! Local command-line host for the durable Git publication controller.

use std::{
    env,
    fs::{File, OpenOptions},
    io,
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result, bail, ensure};
use setpoint::{CancellationToken, Controller, Runtime, SqliteStore, Store};
use setpoint_git::{GitOutput, GitOutputController, read_target};

#[tokio::main]
async fn main() -> Result<()> {
    let arguments: Vec<_> = env::args().skip(1).collect();
    let [mode, database, config, rest @ ..] = arguments.as_slice() else {
        bail!(
            "usage: setpoint-git serve DATABASE TARGET.json | submit DATABASE TARGET.json KEY < SPEC.json"
        );
    };
    let database = Path::new(database);
    let target = read_target(Path::new(config))?;
    match (mode.as_str(), rest) {
        ("serve", []) => {
            let _owner = lock(database, ".publisher.lock")?;
            let store = Arc::new(SqliteStore::<GitOutput>::open(database).await?);
            let mut runtime = Runtime::new();
            runtime.register(Controller::new(
                "git-output",
                store,
                GitOutputController::new(target)?,
            ))?;
            let shutdown = CancellationToken::new();
            let running = runtime.run(shutdown.clone());
            tokio::pin!(running);
            #[cfg(unix)]
            let mut terminate =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
            #[cfg(unix)]
            let stop = async {
                tokio::select! {
                    result = tokio::signal::ctrl_c() => result,
                    _ = terminate.recv() => Ok(()),
                }
            };
            #[cfg(not(unix))]
            let stop = tokio::signal::ctrl_c();
            tokio::select! {
                result = &mut running => result?,
                result = stop => { result?; shutdown.cancel(); running.await?; }
            }
        }
        ("submit", [key]) => {
            let spec: GitOutput = serde_json::from_reader(io::stdin().lock())?;
            target.admit(&spec)?;
            ensure!(!key.trim().is_empty(), "publication key is required");
            let _submitter = lock(database, ".submit.lock")?;
            let store = SqliteStore::<GitOutput>::open(database).await?;
            let matches: Vec<_> = store
                .list()
                .await?
                .into_iter()
                .filter(|item| item.metadata.name.as_deref() == Some(key))
                .collect();
            let resource = match matches.as_slice() {
                [] => store.create(spec, Some(key.clone())).await?,
                [item] if item.spec == spec => item.clone(),
                _ => bail!("publication key {key} already has a different declaration"),
            };
            println!("{}", serde_json::to_string(&resource)?);
        }
        _ => bail!("invalid setpoint-git command"),
    }
    Ok(())
}

fn lock(database: &Path, suffix: &str) -> Result<File> {
    let mut path = database.as_os_str().to_owned();
    path.push(suffix);
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    file.try_lock()
        .with_context(|| format!("acquire {suffix} for {}", database.display()))?;
    Ok(file)
}
