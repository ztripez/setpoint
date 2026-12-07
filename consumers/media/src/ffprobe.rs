// @locus component: setpoint.media

//! Bounded asynchronous access to the local ffprobe executable.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};

const JSON_LIMIT: u64 = 4 * 1024 * 1024;
const DIAGNOSTIC_LIMIT: u64 = 64 * 1024;

/// Selected ffprobe observations, decoded directly into the persisted representation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaMetadata {
    /// Version of the provider which produced these observations.
    pub program_version: ProbeVersion,
    /// Container information.
    pub format: ContainerMetadata,
    /// Streams in the container, preserving their reported indices.
    pub streams: Vec<StreamMetadata>,
}

/// Executable provenance reported by ffprobe itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeVersion {
    /// ffprobe's version string.
    pub version: String,
}

/// Container observations; absent values remain absent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContainerMetadata {
    /// Provider format name, sometimes a comma-separated family of formats.
    pub format_name: String,
    /// Provider's decimal seconds string, without lossy floating-point conversion.
    pub duration: Option<String>,
    /// Embedded container tags; names and values are preserved.
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

/// Technical properties and embedded tags for one stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamMetadata {
    /// Container stream index.
    pub index: u32,
    /// Reported stream type, such as audio, video, or subtitle.
    pub codec_type: Option<String>,
    /// Codec name when recognized.
    pub codec_name: Option<String>,
    /// Video width in pixels, when applicable.
    pub width: Option<u32>,
    /// Video height in pixels, when applicable.
    pub height: Option<u32>,
    /// Provider's sample-rate string in Hz, when applicable.
    pub sample_rate: Option<String>,
    /// Audio channel count, when applicable.
    pub channels: Option<u32>,
    /// Embedded stream tags.
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

/// Provider failures that must never be reported as successful metadata.
#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
    /// Executable, pipe, or process-management failure.
    #[error("ffprobe I/O failed: {0}")]
    Io(#[from] std::io::Error),
    /// The provider exceeded its execution deadline.
    #[error("ffprobe exceeded its execution deadline")]
    Timeout,
    /// A bounded output stream was exceeded.
    #[error("ffprobe {0} exceeded its output limit")]
    OutputLimit(&'static str),
    /// The provider rejected the input or otherwise exited unsuccessfully.
    #[error("ffprobe exited with {status}: {diagnostic}")]
    Exit {
        /// Operating-system exit status.
        status: String,
        /// Bounded provider diagnostics.
        diagnostic: String,
    },
    /// Successful output was not valid typed JSON metadata.
    #[error("invalid ffprobe JSON: {0}")]
    Decode(#[from] serde_json::Error),
    /// Required observations or subprocess pipes were missing.
    #[error("invalid ffprobe output: {0}")]
    Invalid(&'static str),
}

/// Local ffprobe adapter with a 15-second deadline and bounded output.
///
/// The command uses argument arrays, disables stdin, and permits only file protocols.
/// Dropping an active inspection kills its subprocess. This is not an OS sandbox.
#[derive(Clone, Debug)]
pub struct Ffprobe {
    program: PathBuf,
    timeout: Duration,
}

impl Default for Ffprobe {
    fn default() -> Self {
        Self::new("ffprobe")
    }
}

impl Ffprobe {
    /// Use a specific executable, or a name to resolve through PATH.
    pub fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            timeout: Duration::from_secs(15),
        }
    }

    /// Inspect one local file without blocking an async worker thread.
    /// # Errors
    /// Returns spawn, timeout, oversized output, unsuccessful exit, or invalid JSON
    /// errors. Timeout and output failures kill and reap the subprocess.
    pub async fn inspect(&self, path: &Path) -> Result<MediaMetadata, ProbeError> {
        let mut child = Command::new(&self.program)
            .args([
                "-v",
                "error",
                "-protocol_whitelist",
                "file",
                "-of",
                "json=string_validation=fail",
                "-show_program_version",
                "-show_format",
                "-show_streams",
                "-i",
            ])
            .arg(path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let stdout = child
            .stdout
            .take()
            .ok_or(ProbeError::Invalid("missing stdout pipe"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or(ProbeError::Invalid("missing stderr pipe"))?;
        let result = tokio::time::timeout(self.timeout, async {
            tokio::try_join!(
                read_bounded(stdout, JSON_LIMIT, "stdout"),
                read_bounded(stderr, DIAGNOSTIC_LIMIT, "stderr"),
                async { child.wait().await.map_err(ProbeError::from) },
            )
        })
        .await
        .unwrap_or(Err(ProbeError::Timeout));
        let (stdout, stderr, status) = match result {
            Ok(output) => output,
            Err(error) => {
                // wait() is cancellation-safe; retain the child until it is reaped.
                if child.try_wait()?.is_none() {
                    child.kill().await?;
                }
                return Err(error);
            }
        };
        if !status.success() {
            return Err(ProbeError::Exit {
                status: status.to_string(),
                diagnostic: String::from_utf8_lossy(&stderr).trim().to_owned(),
            });
        }
        let metadata: MediaMetadata = serde_json::from_slice(&stdout)?;
        if metadata.program_version.version.trim().is_empty()
            || metadata.format.format_name.trim().is_empty()
        {
            return Err(ProbeError::Invalid("empty provider version or format name"));
        }
        Ok(metadata)
    }
}

async fn read_bounded(
    reader: impl AsyncRead + Unpin,
    limit: u64,
    stream: &'static str,
) -> Result<Vec<u8>, ProbeError> {
    let mut bytes = Vec::new();
    reader.take(limit + 1).read_to_end(&mut bytes).await?;
    if bytes.len() as u64 > limit {
        return Err(ProbeError::OutputLimit(stream));
    }
    Ok(bytes)
}

#[cfg(test)]
#[path = "ffprobe_tests.rs"]
mod tests;
