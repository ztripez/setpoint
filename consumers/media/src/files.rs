// @locus component: setpoint.media

use std::path::{Component, Path, PathBuf};

use setpoint::{Resource, ResourceId};
use tokio::fs;

use crate::{Error, ImportJob, MediaItem, SourceStamp};

pub(crate) const PARTIAL: &str = ".partial";

#[derive(Clone)]
pub(crate) struct LibraryFiles {
    pub root: PathBuf,
}

impl LibraryFiles {
    pub async fn open(path: &Path) -> Result<Self, Error> {
        fs::create_dir_all(path).await?;
        let root = fs::canonicalize(path).await?;
        ensure_directory(&root.join("files")).await?;
        Ok(Self { root })
    }

    pub async fn input(&self, source: &Path, file_name: String) -> Result<MediaItem, Error> {
        validate_name(&file_name)?;
        let source = fs::canonicalize(source).await?;
        if source.starts_with(&self.root) {
            return Err(Error::Invalid(
                "source must be outside the state directory".into(),
            ));
        }
        stamp(&fs::metadata(&source).await?)?;
        Ok(MediaItem { source, file_name })
    }

    pub fn directory(&self, job: ResourceId) -> PathBuf {
        self.root.join("files").join(job.to_string())
    }

    pub fn destination(&self, job: &Resource<ImportJob>) -> PathBuf {
        self.directory(job.metadata.uid)
            .join(&job.spec.input.file_name)
    }

    pub fn partial(&self, job: ResourceId) -> PathBuf {
        self.directory(job).join(PARTIAL)
    }

    pub async fn prepare(&self, job: &Resource<ImportJob>) -> Result<(), Error> {
        validate_name(&job.spec.input.file_name)?;
        ensure_directory(&self.root.join("files")).await?;
        ensure_directory(&self.directory(job.metadata.uid)).await?;
        regular_file_size(&self.partial(job.metadata.uid)).await?;
        regular_file_size(&self.destination(job)).await?;
        Ok(())
    }

    pub async fn cleanup(&self, job: &Resource<ImportJob>) -> Result<(), Error> {
        validate_name(&job.spec.input.file_name)?;
        check_directory(&self.root.join("files")).await?;
        let directory = self.directory(job.metadata.uid);
        if !check_directory(&directory).await? {
            return Ok(());
        }
        for path in [self.partial(job.metadata.uid), self.destination(job)] {
            if regular_file_size(&path).await?.is_some() {
                fs::remove_file(path).await?;
            }
        }
        // Refuse unexpected files instead of recursively deleting unknown content.
        fs::remove_dir(directory).await?;
        Ok(())
    }
}

pub(crate) fn stamp(metadata: &std::fs::Metadata) -> Result<SourceStamp, Error> {
    if !metadata.is_file() {
        return Err(Error::Invalid("source must be a regular file".into()));
    }
    Ok(SourceStamp {
        bytes: metadata.len(),
        modified: metadata.modified()?,
    })
}

pub(crate) fn validate_name(name: &str) -> Result<(), Error> {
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

pub(crate) async fn regular_file_size(path: &Path) -> Result<Option<u64>, Error> {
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
