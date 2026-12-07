// @locus component: setpoint.module_tooling
// @locus depends: setpoint.module

//! Atomic publication of validated local module bundles.
use crate::{Executor, build::Prepared};
use anyhow::{Context, ensure};
pub use setpoint_module::COMPONENT_FILE;
use setpoint_module::{MANIFEST_FILE, Manifest};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub fn verify(directory: &Path, executor: &Executor) -> anyhow::Result<Manifest> {
    Ok(executor
        .runtime
        .block_on(setpoint_module::verify(directory, &executor.host))?)
}

pub fn publish(
    prepared: Prepared,
    output: Option<&Path>,
    executor: &Executor,
) -> anyhow::Result<PathBuf> {
    let parent = output.unwrap_or(&prepared.output_root);
    std::fs::create_dir_all(parent).context("create artifact parent directory")?;
    let parent = parent.canonicalize()?;
    let manifest = Manifest::from_component(prepared.name, prepared.version, &prepared.bytes);
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
    // Address the entire descriptor, including identity and the component digest.
    // Identical component bytes under different names/versions remain distinct bundles.
    let address = format!("{:x}", Sha256::digest(&manifest_bytes));
    let destination = parent.join(address);
    if destination.exists() {
        ensure!(
            verify(&destination, executor)? == manifest,
            "existing artifact differs from this build"
        );
        return Ok(destination);
    }
    let staging = tempfile::Builder::new()
        .prefix(".setpoint-build-")
        .tempdir_in(&parent)?;
    std::fs::write(staging.path().join(COMPONENT_FILE), prepared.bytes)?;
    std::fs::write(staging.path().join(MANIFEST_FILE), manifest_bytes)?;
    verify(staging.path(), executor)?;
    if let Err(error) = std::fs::rename(staging.path(), &destination) {
        // A concurrent identical build may publish first. Verify it rather than
        // overwrite or silently accept different/corrupt content.
        if !destination.exists() {
            return Err(error).context("publish module bundle");
        }
        ensure!(
            verify(&destination, executor)? == manifest,
            "concurrent artifact differs from this build"
        );
    }
    Ok(destination)
}
