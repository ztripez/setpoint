//! Optional loopback REST/SSE hosting over Setpoint stores and bounded WASM calls.
//!
//! HTTP mutations change desired specs or request deletion. Stores and controllers
//! retain ownership of revisions, observations, finalizers, scheduling, and history.
mod invocation;
#[cfg(test)]
mod invocation_tests;
mod settings;
use axum::{Json, routing::get};
pub use invocation::{Invocation, InvocationStatus, ModuleInfo, Modules};
use setpoint::{CancellationToken, Controller, Runtime, SqliteStore, Store};
use setpoint_server::{Options, Registry};
use setpoint_wasm::Host;
pub use settings::{ModuleSettings, SettingsSnapshot};
use std::{
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::net::TcpListener;

/// Startup, runtime, or serving failure. A peer failure stops the whole daemon.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Invalid daemon configuration.
    #[error("invalid daemon configuration: {0}")]
    Config(String),
    /// Filesystem, listener, or HTTP I/O failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Database access failed.
    #[error(transparent)]
    Store(#[from] setpoint::StoreError),
    /// Controller runtime failed.
    #[error(transparent)]
    Runtime(#[from] setpoint::RuntimeError),
    /// Module bundle validation failed.
    #[error(transparent)]
    Module(#[from] setpoint_module::Error),
    /// Component execution failed.
    #[error(transparent)]
    Wasm(#[from] setpoint_wasm::Error),
    /// Registration, admission, or transport configuration failed.
    #[error(transparent)]
    Server(#[from] setpoint_server::Error),
    /// A startup filesystem worker failed.
    #[error(transparent)]
    Worker(#[from] tokio::task::JoinError),
    /// Shared HTTP/runtime serving failed.
    #[error(transparent)]
    Serve(#[from] setpoint_server::ServeError<setpoint::RuntimeError>),
}

/// One exclusive local invocation runtime with shared REST/SSE access.
pub struct Daemon {
    registry: Registry,
    modules: Modules,
    runtime: Runtime,
    // The advisory sidecar lock protects this database across daemon processes.
    _ownership: File,
}
impl Daemon {
    /// Open durable storage, acquire exclusive daemon ownership, and verify modules.
    ///
    /// Database parent directories must exist. Bundle paths are operator-selected;
    /// HTTP callers cannot load arbitrary filesystem paths or install modules.
    /// # Errors
    /// Returns ownership conflicts, invalid modules, database, filesystem, or host errors.
    pub async fn open(
        database: impl AsRef<Path>,
        entries: impl IntoIterator<Item = (String, PathBuf)>,
    ) -> Result<Self, Error> {
        let path = database.as_ref().to_owned();
        let (path, ownership) = tokio::task::spawn_blocking(move || lock_database(&path)).await??;
        let host = Host::new().await?;
        let modules = Modules::load(entries, &host).await?;
        let store = Arc::new(SqliteStore::<Invocation>::open(&path).await?);
        let settings = Arc::new(SqliteStore::<ModuleSettings>::open(&path).await?);
        let mut registry = Registry::default();
        registry.register(
            store.clone(),
            "Pure invocation of a configured, digest-pinned WASM module",
            settings::InvocationAdmission {
                modules: modules.clone(),
                settings: settings.clone(),
            },
        )?;
        registry.register(
            settings.clone(),
            "Saved settings for an installed WASM module instance",
            settings::SettingsAdmission {
                modules: modules.clone(),
                host: host.clone(),
            },
        )?;
        for definition in modules.definitions()? {
            registry.register_settings(
                definition.clone(),
                settings::SettingsResolver {
                    store: settings.clone(),
                    definition,
                    modules: modules.clone(),
                },
            )?;
        }
        let mut runtime = Runtime::new();
        runtime.register(
            Controller::new(
                "module-invocations",
                store,
                invocation::InvocationController {
                    host,
                    modules: modules.clone(),
                    settings: settings.clone(),
                },
            )
            .watches_all(settings.watch().await?),
        )?;
        Ok(Self {
            registry,
            modules,
            runtime,
            _ownership: ownership,
        })
    }

    /// Serve HTTP and controllers together; consume ownership to prevent duplicate runs.
    ///
    /// Cancellation or failure stops admission and SSE, then allows ten seconds
    /// for outstanding requests/reconciliations to drain. Interrupted pure calls
    /// can be repeated safely on restart. A peer failure is returned to the caller.
    /// # Panics
    /// Rejects extension route collisions with the standard API or `/modules`.
    /// # Errors
    /// Returns listener, HTTP, runtime, or shutdown-deadline failures.
    pub async fn serve(
        self,
        listener: TcpListener,
        mut options: Options,
        shutdown: CancellationToken,
    ) -> Result<(), Error> {
        let stop = shutdown.child_token();
        let infos = self.modules.infos();
        options.api_routes = options.api_routes.route(
            "/modules",
            get(move || std::future::ready(Json(infos.clone()))),
        );
        let routes =
            setpoint_server::router(self.registry, listener.local_addr()?, options, stop.clone())
                .await?;
        setpoint_server::serve(listener, routes, stop, |token| self.runtime.run(token)).await?;
        Ok(())
    }
}
fn lock_database(path: &Path) -> Result<(PathBuf, File), Error> {
    let database = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    let path = path.canonicalize()?;
    let mut lock_path = path.as_os_str().to_owned();
    lock_path.push(".daemon.lock");
    let ownership = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)?;
    ownership
        .try_lock()
        .map_err(|error| Error::Config(format!("cannot acquire database daemon lock: {error}")))?;
    drop(database);
    Ok((path, ownership))
}
