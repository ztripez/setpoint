use super::*;
use crate::probe_tests::audio;

#[tokio::test]
async fn actual_ffprobe_reads_embedded_tags_and_technical_properties() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("source with spaces.wav");
    audio(&path, "Fixture title").await?;
    let result = Ffprobe::default().inspect(&path).await?;
    assert_eq!(result.format.format_name, "wav");
    assert_eq!(
        result.format.tags.get("title").map(String::as_str),
        Some("Fixture title")
    );
    assert_eq!(result.streams[0].codec_type.as_deref(), Some("audio"));
    assert_eq!(result.streams[0].sample_rate.as_deref(), Some("8000"));
    assert_eq!(result.streams[0].width, None);
    assert_ne!(result.program_version.version.len(), 0);
    let invalid = dir.path().join("invalid.wav");
    tokio::fs::write(&invalid, b"not a media container").await?;
    assert!(matches!(
        Ffprobe::default().inspect(&invalid).await,
        Err(ProbeError::Exit { .. })
    ));
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn malformed_success_and_excessive_output_are_rejected() -> anyhow::Result<()> {
    use crate::probe_tests::script;
    let dir = tempfile::tempdir()?;
    let malformed = script(dir.path(), "malformed", "printf '{}'").await?;
    assert!(matches!(
        Ffprobe::new(malformed).inspect(Path::new("unused")).await,
        Err(ProbeError::Decode(_))
    ));
    let oversized = script(dir.path(), "oversized", "exec head -c 4194305 /dev/zero").await?;
    assert!(matches!(
        Ffprobe::new(oversized).inspect(Path::new("unused")).await,
        Err(ProbeError::OutputLimit("stdout"))
    ));
    let failed = script(dir.path(), "failed", "printf 'decoder failed' >&2\nexit 3").await?;
    assert!(
        matches!(Ffprobe::new(failed).inspect(Path::new("unused")).await, Err(ProbeError::Exit { diagnostic, .. }) if diagnostic == "decoder failed")
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn timeout_and_cancellation_terminate_the_subprocess() -> anyhow::Result<()> {
    use crate::probe_tests::script;
    let dir = tempfile::tempdir()?;
    let sleeper = script(
        dir.path(),
        "sleeper",
        "printf '%s' $$ > \"$dir/pid\"\nexec sleep 60",
    )
    .await?;
    let provider = Ffprobe {
        program: sleeper.clone(),
        timeout: Duration::from_millis(150),
    };
    assert!(matches!(
        provider.inspect(Path::new("unused")).await,
        Err(ProbeError::Timeout)
    ));
    let pid = tokio::fs::read_to_string(dir.path().join("pid")).await?;
    assert!(!Path::new("/proc").join(pid).exists());
    tokio::fs::remove_file(dir.path().join("pid")).await?;
    let provider = Ffprobe::new(sleeper);
    let task = tokio::spawn(async move { provider.inspect(Path::new("unused")).await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !dir.path().join("pid").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let pid = tokio::fs::read_to_string(dir.path().join("pid")).await?;
    task.abort();
    assert!(matches!(task.await, Err(error) if error.is_cancelled()));
    tokio::time::timeout(Duration::from_secs(3), async {
        while Path::new("/proc").join(&pid).exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}
