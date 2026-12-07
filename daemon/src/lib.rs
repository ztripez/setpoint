// @locus component: setpoint.daemon
// @locus depends: setpoint.api
// @locus depends: setpoint.server
// @locus depends: setpoint.wasm

//! Loopback REST and SSE hosting over Setpoint stores and bounded WASM calls.
//!
//! HTTP mutations change desired specs or request deletion. Stores and controllers
//! retain ownership of revisions, observations, finalizers, scheduling, and history.
//! Enable `sqlite` (default), `postgres`, or both. The optional `mcp` feature
//! exposes the same registry through the server's MCP adapter.
#[cfg(not(any(feature = "sqlite", feature = "postgres")))]
compile_error!("setpoint-daemon requires at least one of the sqlite or postgres features");

mod invocation;
use axum::http::Method;
pub use invocation::{Invocation, InvocationStatus, ModuleInfo, Modules};
#[cfg(feature = "mcp")]
use setpoint::ResourceSpec;
#[cfg(feature = "sqlite")]
use setpoint::SqliteStore;
use setpoint::{CancellationToken, Controller, Runtime, Store};
#[cfg(feature = "postgres")]
use setpoint::{PostgresDatabase, PostgresOwnership};
use setpoint_server::{NoArguments, Operation, Options, Registry};
use setpoint_wasm::Host;
#[cfg(feature = "sqlite")]
use std::{
    fs::{File, OpenOptions},
    path::Path,
};
use std::{path::PathBuf, sync::Arc};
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
    runtime: Runtime,
    _ownership: Ownership,
}
enum Ownership {
    #[cfg(feature = "sqlite")]
    Sqlite { _lock: File },
    #[cfg(feature = "postgres")]
    Postgres { _lock: PostgresOwnership },
}

impl Daemon {
    /// Open durable storage, acquire exclusive daemon ownership, and verify modules.
    ///
    /// Database parent directories must exist. Bundle paths are operator-selected;
    /// HTTP callers cannot load arbitrary filesystem paths or install modules.
    /// # Errors
    /// Returns ownership conflicts, invalid modules, database, filesystem, or host errors.
    #[cfg(feature = "sqlite")]
    pub async fn open(
        database: impl AsRef<Path>,
        entries: impl IntoIterator<Item = (String, PathBuf)>,
    ) -> Result<Self, Error> {
        let path = database.as_ref().to_owned();
        let (path, ownership) = tokio::task::spawn_blocking(move || lock_database(&path)).await??;
        let store = SqliteStore::<Invocation>::open(path).await?;
        Self::open_with_store(entries, store, Ownership::Sqlite { _lock: ownership }).await
    }

    /// Open an invocation runtime using the configured `PostgreSQL` database.
    /// # Errors
    /// Returns ownership, database, module, or host initialization errors.
    #[cfg(feature = "postgres")]
    pub async fn open_postgres(
        url: &str,
        entries: impl IntoIterator<Item = (String, PathBuf)>,
    ) -> Result<Self, Error> {
        let database = PostgresDatabase::connect(url).await?;
        let ownership = database.try_own("setpoint/daemon").await?;
        let store = database.store::<Invocation>()?;
        Self::open_with_store(entries, store, Ownership::Postgres { _lock: ownership }).await
    }

    async fn open_with_store(
        entries: impl IntoIterator<Item = (String, PathBuf)>,
        store: impl Store<Invocation>,
        ownership: Ownership,
    ) -> Result<Self, Error> {
        let host = Host::new().await?;
        let modules = Modules::load(entries, &host).await?;
        let store = Arc::new(store);
        let mut registry = Registry::default();
        let admission = modules.clone();
        registry.register(
            store.clone(),
            "Pure invocation of a configured, digest-pinned WASM module",
            move |spec| {
                admission.admit(&spec)?;
                Ok(spec)
            },
        )?;
        #[cfg(feature = "mcp")]
        registry.expose_mcp_resources(Invocation::KIND)?;
        register_module_catalog(&mut registry, modules.infos())?;
        let mut runtime = Runtime::new();
        runtime.register(Controller::new(
            "module-invocations",
            store,
            invocation::InvocationController { host, modules },
        ))?;
        Ok(Self {
            registry,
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
    /// Rejects application route collisions with the shared API.
    /// # Errors
    /// Returns listener, HTTP, runtime, or shutdown-deadline failures.
    pub async fn serve(
        self,
        listener: TcpListener,
        options: Options,
        shutdown: CancellationToken,
    ) -> Result<(), Error> {
        let stop = shutdown.child_token();
        let routes =
            setpoint_server::router(self.registry, listener.local_addr()?, options, stop.clone())
                .await?;
        setpoint_server::serve(listener, routes, stop, |token| self.runtime.run(token)).await?;
        Ok(())
    }
}
fn register_module_catalog(
    registry: &mut Registry,
    infos: Vec<ModuleInfo>,
) -> Result<(), setpoint_server::Error> {
    registry.register_operation(
        Operation {
            method: Method::GET,
            path: "/modules",
            tool: "setpoint_modules",
            description: "List the daemon's configured module aliases and pinned manifests.",
        },
        move |_: NoArguments| std::future::ready(Ok(infos.clone())),
    )
}

#[cfg(all(test, feature = "mcp"))]
mod catalog_tests;

#[cfg(feature = "sqlite")]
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
