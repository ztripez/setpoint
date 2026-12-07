// @locus component: setpoint.filesystem
// @locus depends: setpoint.api

//! Adapter implementation utility for explicitly owned filesystem outputs.

use crate::Error;
use setpoint::ResourceId;
use std::path::{Component, Path, PathBuf};
use tokio::fs;

const PARTIAL: &str = ".partial";

/// Owned file operations shared by concrete local import and HTTP download adapters.
///
/// The state directory must be exclusively controlled by this application.
/// Checks reject symlinks but do not protect against hostile filesystem races.
#[derive(Clone, Debug)]
pub struct OwnedFiles {
    root: PathBuf,
    namespace: &'static str,
}

impl OwnedFiles {
    /// Open/create the state directory without acquiring per-resource files.
    /// # Errors
    /// Returns filesystem failures. No resource directory is created here.
    pub async fn open(directory: impl AsRef<Path>, namespace: &'static str) -> Result<Self, Error> {
        validate_name(namespace)?;
        fs::create_dir_all(directory.as_ref()).await?;
        Ok(Self {
            root: fs::canonicalize(directory).await?,
            namespace,
        })
    }

    /// Canonical application-controlled state directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Compute the directory exclusively owned by one resource identity.
    #[must_use]
    pub fn directory(&self, uid: ResourceId) -> PathBuf {
        self.root.join(self.namespace).join(uid.to_string())
    }

    /// Compute the published path from persisted ownership, including old intent.
    #[must_use]
    pub fn destination(&self, uid: ResourceId, file_name: &str) -> PathBuf {
        self.directory(uid).join(file_name)
    }

    /// Reserved staging name under the resource-owned directory.
    #[must_use]
    pub fn partial(&self, uid: ResourceId) -> PathBuf {
        self.directory(uid).join(PARTIAL)
    }

    /// Create owned directories and reject unexpected file types at both names.
    /// # Errors
    /// Returns invalid names, symlinks, wrong file types or filesystem failures.
    pub async fn prepare(&self, uid: ResourceId, file_name: &str) -> Result<(), Error> {
        validate_name(file_name)?;
        ensure_directory(&self.root.join(self.namespace)).await?;
        ensure_directory(&self.directory(uid)).await?;
        regular_file_size(&self.partial(uid)).await?;
        regular_file_size(&self.destination(uid, file_name)).await?;
        Ok(())
    }

    /// Remove only the named output and staging, then the empty resource directory.
    /// Unexpected entries prevent directory removal and must retain caller ownership.
    /// # Errors
    /// Returns invalid names, unexpected entries or filesystem failures.
    pub async fn cleanup(&self, uid: ResourceId, file_name: &str) -> Result<(), Error> {
        validate_name(file_name)?;
        check_directory(&self.root.join(self.namespace)).await?;
        let directory = self.directory(uid);
        if !check_directory(&directory).await? {
            return Ok(());
        }
        for path in [self.partial(uid), self.destination(uid, file_name)] {
            if regular_file_size(&path).await?.is_some() {
                fs::remove_file(path).await?;
            }
        }
        // Unexpected entries retain the ownership record and finalizer.
        fs::remove_dir(directory).await?;
        Ok(())
    }
}

/// Validate a single normal filename, excluding the reserved staging name.
/// # Errors
/// Rejects separators, traversal, empty names and the reserved name.
pub fn validate_name(name: &str) -> Result<(), Error> {
    let mut components = Path::new(name).components();
    if name == PARTIAL
        || name.contains(['/', '\\', '\0'])
        || !matches!(components.next(), Some(Component::Normal(_)))
        || components.next().is_some()
    {
        return Err(Error::Invalid(
            "file_name must be one filename; .partial is reserved".into(),
        ));
    }
    Ok(())
}

/// Observe a regular file without following a final-component symlink.
/// # Errors
/// Returns invalid file types or filesystem failures; only absence returns None.
pub async fn regular_file_size(path: &Path) -> Result<Option<u64>, Error> {
    match fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata.len())),
        Ok(_) => Err(Error::Invalid(format!(
            "{} is not a regular file",
            path.display()
        ))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn check_directory(path: &Path) -> Result<bool, Error> {
    match fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(_) => Err(Error::Invalid(format!(
            "{} is not a directory",
            path.display()
        ))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

async fn ensure_directory(path: &Path) -> Result<(), Error> {
    if !check_directory(path).await? {
        match fs::create_dir(path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                check_directory(path).await?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}
