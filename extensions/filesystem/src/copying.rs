// @locus component: setpoint.filesystem

//! Bounded byte-copy work shared by library lifecycles; callers own permission and checkpoints.
use crate::{
    FileSource, FileStamp,
    transfer::{CHUNK, Error, digest, exists, file_stamp, same_file},
};
use std::{io::SeekFrom, path::Path};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

#[cfg(test)]
mod tests;

/// One copy step's result; the caller persists its own lifecycle checkpoint.
pub enum Progress {
    /// Synced prefix; bytes written beyond this offset may be discarded on retry.
    Copying {
        /// Durable prefix length after this step.
        copied_bytes: u64,
    },
    /// Complete staging bytes, verified before the caller commits a destination name.
    Complete {
        /// Completed staging observation.
        output: FileStamp,
        /// Digest of all staging bytes.
        sha256: String,
    },
}

/// Copy one bounded chunk into caller-owned staging, recovering an unacknowledged suffix.
/// The caller must validate directories, reserve the staging name and persist the returned
/// offset before requesting another step. This never publishes or removes the source.
/// # Errors
/// Rejects changed source stamps, missing/truncated prefixes, source aliases and IO failures.
pub async fn step(
    source_file: &FileSource,
    partial: &Path,
    copied: u64,
) -> Result<Progress, Error> {
    if file_stamp(&source_file.path).await? != source_file.stamp {
        return Err(Error::Invalid(
            "inspected source changed before copying".into(),
        ));
    }
    let mut output = if exists(partial).await? {
        file_stamp(partial).await?;
        if same_file(partial, &source_file.path).await? {
            return Err(Error::Invalid(
                "copy staging aliases its source; refusing to truncate".into(),
            ));
        }
        fs::OpenOptions::new().write(true).open(partial).await?
    } else {
        if copied != 0 {
            return Err(Error::Invalid(
                "publication staging prefix is missing".into(),
            ));
        }
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(partial)
            .await?
    };
    if output.metadata().await?.len() < copied {
        return Err(Error::Invalid(
            "publication staging prefix was truncated".into(),
        ));
    }
    output.set_len(copied).await?;
    output.seek(SeekFrom::Start(copied)).await?;
    let mut source = fs::File::open(&source_file.path).await?;
    source.seek(SeekFrom::Start(copied)).await?;
    let mut buffer = vec![0; CHUNK];
    let bytes = source.read(&mut buffer).await?;
    output.write_all(&buffer[..bytes]).await?;
    output.sync_all().await?;
    let offset = copied
        .checked_add(bytes as u64)
        .ok_or_else(|| Error::Invalid("publication length overflow".into()))?;
    if offset > source_file.stamp.bytes || file_stamp(&source_file.path).await? != source_file.stamp
    {
        return Err(Error::Invalid(
            "inspected source changed during copying".into(),
        ));
    }
    if offset < source_file.stamp.bytes {
        if bytes == 0 {
            return Err(Error::Invalid(
                "source ended before its inspected length".into(),
            ));
        }
        return Ok(Progress::Copying {
            copied_bytes: offset,
        });
    }
    let output = file_stamp(partial).await?;
    let sha256 = digest(partial).await?;
    if file_stamp(partial).await? != output {
        return Err(Error::Invalid("staging changed during verification".into()));
    }
    Ok(Progress::Complete { output, sha256 })
}
