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
use setpoint::{
    CancellationToken, Controller, PostgresDatabase, PostgresOwnership, Runtime, SqliteStore, Store,
};
use setpoint_git::{GitOutput, GitOutputController, read_target};

enum Database<'a> {
    Sqlite(&'a Path),
    Postgres(&'a Path),
}

struct Opened {
    store: Arc<dyn Store<GitOutput>>,
    _local_lock: Option<File>,
    _database_lock: Option<PostgresOwnership>,
}

impl Database<'_> {
    async fn open(self, lock_name: &str, repository_lock: Option<&Path>) -> Result<Opened> {
        match self {
            Self::Sqlite(path) => {
                let owner = lock(path, lock_name)?;
                Ok(Opened {
                    store: Arc::new(SqliteStore::<GitOutput>::open(path).await?),
                    _local_lock: Some(owner),
                    _database_lock: None,
                })
            }
            Self::Postgres(path) => {
                let owner = repository_lock
                    .map(|path| lock(path, lock_name))
                    .transpose()?;
                let url = std::fs::read_to_string(path).context("read PostgreSQL URL file")?;
                let database = PostgresDatabase::connect(url.trim()).await?;
                let slot = database
                    .try_own(&format!("setpoint/git{lock_name}"))
                    .await?;
                Ok(Opened {
                    store: Arc::new(database.store::<GitOutput>()?),
                    _local_lock: owner,
                    _database_lock: Some(slot),
                })
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let arguments: Vec<_> = env::args().skip(1).collect();
    let (mode, database, config, rest) = match arguments.as_slice() {
        [mode, flag, url_file, config, rest @ ..] if flag == "--postgres" => {
            (mode, Database::Postgres(Path::new(url_file)), config, rest)
        }
        [mode, database, config, rest @ ..] if !database.starts_with("--") => {
            (mode, Database::Sqlite(Path::new(database)), config, rest)
        }
        _ => bail!(
            "usage: setpoint-git serve (DATABASE | --postgres URL_FILE) TARGET.json | \
             submit (DATABASE | --postgres URL_FILE) TARGET.json KEY < SPEC.json"
        ),
    };
    let target = read_target(Path::new(config))?;
    match (mode.as_str(), rest) {
        ("serve", []) => {
            let directory = target.git_directory.clone();
            let controller = GitOutputController::new(target)?;
            let opened = database.open(".publisher.lock", Some(&directory)).await?;
            let mut runtime = Runtime::new();
            runtime.register(Controller::new(
                "git-output",
                opened.store.clone(),
                controller,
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
            let opened = database.open(".submit.lock", None).await?;
            let matches: Vec<_> = opened
                .store
                .list()
                .await?
                .into_iter()
                .filter(|item| item.metadata.name.as_deref() == Some(key))
                .collect();
            let resource = match matches.as_slice() {
                [] => opened.store.create(spec, Some(key.clone())).await?,
                [item] if item.spec == spec => item.clone(),
                _ => bail!("publication key {key} already has a different declaration"),
            };
            println!("{}", serde_json::to_string(&resource)?);
        }
        _ => bail!("invalid setpoint-git command"),
    }
    Ok(())
}

fn lock(path: &Path, suffix: &str) -> Result<File> {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(name)?;
    file.try_lock()
        .with_context(|| format!("acquire {suffix} for {}", path.display()))?;
    Ok(file)
}
