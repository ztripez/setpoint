// @locus component: setpoint.publication

//! Explicit retained replacement in trusted directories. This module never selects a predecessor.
use setpoint_filesystem::{
    FileStamp,
    transfer::{self, Error},
};
use std::path::{Path, PathBuf};
use tokio::fs;

/// Frozen private names supplied by the application, never inferred from a media model.
#[derive(Clone, Debug)]
pub struct Paths {
    /// Complete, verified staging file retained until the journal acknowledges commit.
    pub staging: PathBuf,
    /// Reviewed destination to replace.
    pub destination: PathBuf,
    /// Retained predecessor; cleanup never removes this file.
    pub backup: PathBuf,
    /// Private hard link to staging used for the atomic rename.
    pub swap: PathBuf,
    /// Shared cooperative lock used by all transitions in this directory.
    pub lock: PathBuf,
}
impl Paths {
    fn parent(&self) -> Result<&Path, Error> {
        let paths = [
            &self.staging,
            &self.destination,
            &self.backup,
            &self.swap,
            &self.lock,
        ];
        let parent = self
            .destination
            .parent()
            .ok_or_else(|| Error::Invalid("replacement has no parent".into()))?;
        for (index, path) in paths.iter().enumerate() {
            if !path.is_absolute() || path.parent() != Some(parent) || paths[..index].contains(path)
            {
                return Err(Error::Invalid(
                    "replacement names must be distinct absolute paths in one trusted directory"
                        .into(),
                ));
            }
        }
        Ok(parent)
    }
    async fn sync(&self) -> Result<(), Error> {
        fs::File::open(self.parent()?).await?.sync_all().await?;
        Ok(())
    }
    /// Verify and retain the reviewed predecessor, then reserve a swap while holding the lock.
    ///
    /// The caller must validate trusted parents and authorize preparation. Revalidate desired
    /// state and dependencies after this potentially expensive operation, before committing.
    /// Dropping the returned transaction aborts the commit but retains the backup for recovery.
    /// # Errors
    /// Rejects changed predecessors, foreign private names, missing committed backups and lock contention.
    pub async fn prepare(self, previous: &FileStamp, sha256: &str) -> Result<Prepared, Error> {
        self.parent()?;
        let lock = commit_lock(self.lock.clone()).await?;
        let committed = transfer::same_file(&self.staging, &self.destination).await?;
        if !transfer::exists(&self.backup).await? {
            if committed {
                return Err(Error::Invalid(
                    "replacement backup is missing after commit".into(),
                ));
            }
            verify(&self.destination, previous, sha256).await?;
            fs::hard_link(&self.destination, &self.backup).await?;
            self.sync().await?;
        }
        verify(&self.backup, previous, sha256).await?;
        fs::File::open(&self.backup).await?.sync_all().await?;
        if !committed {
            if !transfer::same_file(&self.backup, &self.destination).await? {
                return Err(Error::Invalid(
                    "destination no longer matches its retained predecessor".into(),
                ));
            }
            if transfer::exists(&self.swap).await? {
                if !transfer::same_file(&self.swap, &self.staging).await? {
                    return Err(Error::Invalid(
                        "replacement swap path belongs to another file".into(),
                    ));
                }
            } else {
                fs::hard_link(&self.staging, &self.swap).await?;
                self.sync().await?;
            }
        }
        Ok(Prepared {
            paths: self,
            previous: previous.clone(),
            _lock: lock,
        })
    }
    /// Recognize a lost commit only with staging identity, new bytes and retained predecessor proof.
    /// Does not create a backup or swap, and needs no source or fresh acquisition authority.
    /// # Errors
    /// Rejects changed staging, missing/changed backups and filesystem failures.
    pub async fn recover(
        &self,
        previous: &FileStamp,
        previous_sha256: &str,
        output: &FileStamp,
        sha256: &str,
    ) -> Result<bool, Error> {
        self.parent()?;
        let _lock = commit_lock(self.lock.clone()).await?;
        if !transfer::exists(&self.destination).await?
            || !transfer::same_file(&self.staging, &self.destination).await?
        {
            return Ok(false);
        }
        verify(&self.staging, output, sha256).await?;
        verify(&self.backup, previous, previous_sha256).await?;
        self.sync().await?;
        Ok(true)
    }
    /// Remove only a swap proven to be the staging inode; retain the backup and destination.
    /// # Errors
    /// Rejects foreign swap ownership, invalid names and IO failures.
    pub async fn cleanup_swap(&self) -> Result<(), Error> {
        self.parent()?;
        if transfer::exists(&self.swap).await? {
            if !transfer::same_file(&self.swap, &self.staging).await? {
                return Err(Error::Invalid(
                    "replacement swap ownership changed; cleanup refused".into(),
                ));
            }
            fs::remove_file(&self.swap).await?;
            self.sync().await?;
        }
        Ok(())
    }
}

/// Prepared replacement holding its cooperative commit lock; cannot be constructed by callers.
pub struct Prepared {
    paths: Paths,
    previous: FileStamp,
    _lock: std::fs::File,
}
impl Prepared {
    /// Commit after the caller revalidates authority; consumes and releases the lock on completion.
    /// Staging and the retained predecessor remain for journal acknowledgement and future recovery.
    /// # Errors
    /// Rejects changed staging, destination or swap ownership and propagates rename/sync failures.
    pub async fn commit(self, output: &FileStamp) -> Result<(), Error> {
        let paths = &self.paths;
        if transfer::file_stamp(&paths.staging).await? != *output {
            return Err(Error::Invalid(
                "staging changed before publication commit".into(),
            ));
        }
        if !transfer::same_file(&paths.staging, &paths.destination).await? {
            if transfer::file_stamp(&paths.destination).await? != self.previous
                || !transfer::same_file(&paths.destination, &paths.backup).await?
                || !transfer::same_file(&paths.staging, &paths.swap).await?
            {
                return Err(Error::Invalid(
                    "replacement inputs changed at commit; previous bytes retained".into(),
                ));
            }
            fs::rename(&paths.swap, &paths.destination).await?;
        }
        paths.sync().await
    }
}

/// Acquire an application-named cooperative lock without waiting on another transition.
/// The descriptor must remain alive until the filesystem transition completes.
/// # Errors
/// Rejects non-regular lock files, contention, IO failures and worker join failures.
pub async fn commit_lock(path: PathBuf) -> Result<std::fs::File, Error> {
    if !path.is_absolute() {
        return Err(Error::Invalid("commit lock path must be absolute".into()));
    }
    tokio::task::spawn_blocking(move || {
        match std::fs::symlink_metadata(&path) {
            Ok(metadata) if !metadata.is_file() => {
                return Err(Error::Invalid(
                    "publication lock must be a regular file".into(),
                ));
            }
            Ok(_) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.try_lock().map_err(|error| {
            Error::Invalid(format!("cannot acquire publication commit lock: {error}"))
        })?;
        Ok(file)
    })
    .await
    .map_err(|error| Error::Invalid(format!("commit lock worker failed: {error}")))?
}
async fn verify(path: &Path, output: &FileStamp, sha256: &str) -> Result<(), Error> {
    if transfer::file_stamp(path).await? != *output
        || transfer::digest(path).await? != sha256
        || transfer::file_stamp(path).await? != *output
    {
        return Err(Error::Invalid(
            "replacement bytes differ from their reviewed fingerprint".into(),
        ));
    }
    Ok(())
}
