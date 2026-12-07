// @locus component: setpoint.wasm

//! Optional component execution above the Setpoint kernel.
//!
//! Components implement `wit/transform.wit`. Each call gets a fresh instance with
//! no host imports, 16 MiB per linear memory, at most one memory/table/instance,
//! 10,000 table elements, and 2 million units of fuel. Input/output are capped at
//! 64 KiB; component files at 8 MiB. Compilation and execution use blocking workers,
//! with two admitted calls per host (including calls whose awaiter was dropped).
//! Fuel bounds guest execution, not compilation time or filesystem latency.

use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use wasmtime::{
    Config, Engine, Store, StoreLimits, StoreLimitsBuilder,
    component::{Component, Linker},
};

mod bindings {
    wasmtime::component::bindgen!({ path: "wit", world: "transform" });
}
use bindings::Transform;

/// Largest accepted component file, in bytes.
pub const COMPONENT_LIMIT: u64 = 8 * 1024 * 1024;
/// Largest accepted invocation input, output, or guest diagnostic, in bytes.
pub const PAYLOAD_LIMIT: usize = 64 * 1024;
const FUEL: u64 = 2_000_000;

/// Canonical provisional interface, embedded for module scaffolding.
pub const TRANSFORM_WIT: &str = include_str!("../wit/transform.wit");

/// Loading, execution, or component contract failure; never a successful result.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A local component file could not be read.
    #[error("component I/O failed: {0}")]
    Io(#[from] std::io::Error),
    /// Exact file bytes did not match the caller's pinned SHA-256.
    #[error("component digest mismatch: expected {expected}, read {actual}")]
    Digest {
        /// SHA-256 required by desired state.
        expected: String,
        /// SHA-256 of the bytes read for this invocation.
        actual: String,
    },
    /// A file, input, output, or guest diagnostic exceeded its bound.
    #[error("component {0} exceeds its size limit")]
    Limit(&'static str),
    /// The binary, ABI, imports, or guest execution failed, including fuel traps.
    #[error("component execution failed: {0:#}")]
    Wasm(#[from] wasmtime::Error),
    /// The guest returned its declared error result.
    #[error("component rejected input: {0}")]
    Guest(String),
    /// A blocking worker panicked or was cancelled.
    #[error("component worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),
    /// The admission semaphore unexpectedly stopped accepting calls.
    #[error("component host closed")]
    Closed,
}

/// Cloneable execution host. Clones share the engine and admission limit.
#[derive(Clone)]
pub struct Host {
    engine: Engine,
    slots: Arc<Semaphore>,
}

impl Host {
    /// Create an isolated component host without blocking an async worker.
    /// # Errors
    /// Returns engine initialization or worker errors.
    pub async fn new() -> Result<Self, Error> {
        let engine = tokio::task::spawn_blocking(|| {
            let mut config = Config::new();
            config.consume_fuel(true);
            Engine::new(&config)
        })
        .await??;
        Ok(Self {
            engine,
            slots: Arc::new(Semaphore::new(2)),
        })
    }

    /// Hash bounded local bytes for an explicit installation/replacement request.
    ///
    /// Execution rereads and verifies the same digest. This does not validate the ABI.
    /// # Errors
    /// Returns I/O, file-size, or worker errors.
    pub async fn digest(path: impl AsRef<Path>) -> Result<String, Error> {
        let path = path.as_ref().to_owned();
        tokio::task::spawn_blocking(move || Ok(digest(&read_component(&path)?))).await?
    }

    /// Execute exact pinned component bytes with a bounded, consumer-defined payload.
    ///
    /// No WASI or other imports are linked. Dropping the future does not abort a
    /// started blocking call; its permit stays held until the fuel-bounded call ends.
    /// Returned bytes still require consumer validation before committing observations.
    /// # Errors
    /// Returns I/O, digest, size, ABI, capability, fuel, memory, guest, or worker errors.
    pub async fn run(&self, path: &Path, expected: &str, input: Vec<u8>) -> Result<Vec<u8>, Error> {
        if input.len() > PAYLOAD_LIMIT {
            return Err(Error::Limit("input"));
        }
        self.with_instance(path, expected, move |store, guest| {
            let result = guest.call_run(store, &input)?;
            match result {
                Ok(output) if output.len() <= PAYLOAD_LIMIT => Ok(output),
                Ok(_) => Err(Error::Limit("output")),
                Err(message) if message.len() <= PAYLOAD_LIMIT => Err(Error::Guest(message)),
                Err(_) => Err(Error::Limit("diagnostic")),
            }
        })
        .await
    }

    /// Check pinned bytes, imports, resource limits, and the transformation ABI.
    ///
    /// Instantiation can execute a component's start functions under the same fuel
    /// and memory limits as a call. The exported `run` function is not invoked.
    /// # Errors
    /// Returns the same loading/instantiation errors as [`Self::run`].
    pub async fn validate(&self, path: &Path, expected: &str) -> Result<(), Error> {
        self.with_instance(path, expected, |_store, _guest| Ok(()))
            .await
    }

    async fn with_instance<T: Send + 'static>(
        &self,
        path: &Path,
        expected: &str,
        call: impl FnOnce(&mut Store<StoreLimits>, Transform) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let permit = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Closed)?;
        let path: PathBuf = path.to_owned();
        let expected = expected.to_owned();
        let engine = self.engine.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let bytes = read_component(&path)?;
            let actual = digest(&bytes);
            if expected != actual {
                return Err(Error::Digest { expected, actual });
            }
            let component = Component::new(&engine, bytes)?;
            let limits = StoreLimitsBuilder::new()
                .memory_size(16 * 1024 * 1024)
                .memories(1)
                .tables(1)
                .instances(1)
                .table_elements(10_000)
                .trap_on_grow_failure(true)
                .build();
            let mut store = Store::new(&engine, limits);
            store.limiter(|limits: &mut StoreLimits| limits);
            store.set_fuel(FUEL)?;
            let linker = Linker::new(&engine);
            let guest = Transform::instantiate(&mut store, &component, &linker)?;
            call(&mut store, guest)
        })
        .await?
    }
}

fn read_component(path: &Path) -> Result<Vec<u8>, Error> {
    // Reject existing devices/FIFOs before open can wait for them. The caller
    // owns the local path; this is not isolation from hostile filesystem races.
    if !std::fs::metadata(path)?.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "component must be a regular file",
        )
        .into());
    }
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "component must be a regular file",
        )
        .into());
    }
    let mut bytes = Vec::new();
    file.take(COMPONENT_LIMIT + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > COMPONENT_LIMIT {
        return Err(Error::Limit("file"));
    }
    Ok(bytes)
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
