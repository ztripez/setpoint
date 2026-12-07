// @locus component: setpoint.module
// @locus depends: setpoint.wasm

//! Canonical local module descriptors and verification shared by builders and hosts.
use serde::{Deserialize, Serialize};
use setpoint_wasm::Host;
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};

/// Fixed component filename within a version-one bundle.
pub const COMPONENT_FILE: &str = "module.wasm";
/// Fixed descriptor filename within a version-one bundle.
pub const MANIFEST_FILE: &str = "module.json";
const MANIFEST_LIMIT: u64 = 64 * 1024;

/// Versioned bundle descriptor, independent of resource state or transport.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Descriptor format; only version one is accepted.
    pub format_version: u32,
    /// Authored package name.
    pub name: String,
    /// Authored package version.
    pub version: semver::Version,
    /// Exact executable component content.
    pub component: Component,
}
/// Component location and byte identity within a bundle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Component {
    /// Must be `module.wasm`; arbitrary relative or absolute paths are rejected.
    pub file: String,
    /// Original component byte length.
    pub size: u64,
    /// Lowercase SHA-256 of original component bytes.
    pub sha256: String,
}
impl Manifest {
    /// Describe exact built component bytes; use [`verify`] before publication.
    pub fn from_component(name: String, version: semver::Version, bytes: &[u8]) -> Self {
        Self {
            format_version: 1,
            name,
            version,
            component: Component {
                file: COMPONENT_FILE.into(),
                size: bytes.len() as u64,
                sha256: format!("{:x}", Sha256::digest(bytes)),
            },
        }
    }
}
/// Descriptor, filesystem, or bounded instantiation failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Filesystem operation failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Descriptor was not valid version-one JSON.
    #[error("decode module.json: {0}")]
    Json(#[from] serde_json::Error),
    /// Descriptor violates the module contract.
    #[error("{0}")]
    Invalid(&'static str),
    /// Component digest, ABI, imports, or instantiation failed validation.
    #[error("validate module component: {0}")]
    Wasm(#[from] setpoint_wasm::Error),
    /// Filesystem worker failed.
    #[error(transparent)]
    Worker(#[from] tokio::task::JoinError),
}
/// Verify a bounded descriptor, size, content digest, imports, and component ABI.
///
/// Disk reads and compilation run off async executor threads. Instantiation can
/// run start functions under host limits; the exported `run` is never called.
/// # Errors
/// Returns invalid descriptor, I/O, size, digest, ABI, or instantiation failures.
pub async fn verify(directory: impl AsRef<Path>, host: &Host) -> Result<Manifest, Error> {
    let directory = directory.as_ref().to_owned();
    let read_path = directory.clone();
    let manifest = tokio::task::spawn_blocking(move || read(&read_path)).await??;
    host.validate(&directory.join(COMPONENT_FILE), &manifest.component.sha256)
        .await?;
    Ok(manifest)
}
fn read(directory: &Path) -> Result<Manifest, Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(directory.join(MANIFEST_FILE))?
        .take(MANIFEST_LIMIT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MANIFEST_LIMIT {
        return Err(Error::Invalid("module manifest exceeds 64 KiB"));
    }
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    if manifest.format_version != 1 {
        return Err(Error::Invalid("unsupported module format"));
    }
    if manifest.name.trim().is_empty() {
        return Err(Error::Invalid("module name must be nonempty"));
    }
    if manifest.component.file != COMPONENT_FILE {
        return Err(Error::Invalid("component file must be module.wasm"));
    }
    if manifest.component.sha256.len() != 64
        || !manifest
            .component
            .sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error::Invalid(
            "component sha256 must contain 64 lowercase hexadecimal characters",
        ));
    }
    if std::fs::metadata(directory.join(COMPONENT_FILE))?.len() != manifest.component.size {
        return Err(Error::Invalid("component size mismatch"));
    }
    Ok(manifest)
}
