//! Exercise real copy recovery without constructing publication or media resources.
use super::*;

#[tokio::test]
async fn copying_recovers_unacknowledged_suffix_and_preserves_source() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("source");
    let partial = directory.path().join("partial");
    let bytes = vec![23; CHUNK + 47];
    fs::write(&source, &bytes).await?;
    let input = FileSource {
        path: source.clone(),
        stamp: file_stamp(&source).await?,
    };
    let Progress::Copying { copied_bytes } = step(&input, &partial, 0).await? else {
        anyhow::bail!("copy did not expose its bounded checkpoint");
    };
    assert_eq!(copied_bytes, CHUNK as u64);
    // Simulate bytes written after the durable prefix, before losing acknowledgement.
    let mut tail = fs::OpenOptions::new().append(true).open(&partial).await?;
    tail.write_all(b"unacknowledged incorrect suffix").await?;
    tail.sync_all().await?;
    drop(tail);
    let Progress::Complete { output, sha256 } = step(&input, &partial, copied_bytes).await? else {
        anyhow::bail!("resumed copy did not finish");
    };
    assert_eq!(output.bytes, bytes.len() as u64);
    assert_eq!(sha256, digest(&source).await?);
    assert_eq!(fs::read(&partial).await?, bytes);
    assert_eq!(fs::read(&source).await?, bytes);
    assert!(!same_file(&source, &partial).await?);
    Ok(())
}

#[tokio::test]
async fn copying_rejects_missing_truncated_and_aliased_prefixes() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("source");
    let partial = directory.path().join("partial");
    fs::write(&source, b"source bytes").await?;
    let input = FileSource {
        path: source.clone(),
        stamp: file_stamp(&source).await?,
    };
    assert!(step(&input, &partial, 4).await.is_err());
    assert!(!exists(&partial).await?);
    fs::write(&partial, b"ab").await?;
    assert!(step(&input, &partial, 4).await.is_err());
    assert_eq!(fs::read(&partial).await?, b"ab");
    fs::remove_file(&partial).await?;
    fs::hard_link(&source, &partial).await?;
    assert!(step(&input, &partial, 0).await.is_err());
    assert_eq!(fs::read(&source).await?, b"source bytes");
    assert_eq!(fs::read(&partial).await?, b"source bytes");
    Ok(())
}

#[tokio::test]
async fn copying_checks_source_before_touching_staging_and_handles_empty_files()
-> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("source");
    let partial = directory.path().join("partial");
    fs::write(&source, b"original").await?;
    let input = FileSource {
        path: source.clone(),
        stamp: file_stamp(&source).await?,
    };
    fs::write(&source, b"changed source bytes").await?;
    fs::write(&partial, b"keep").await?;
    assert!(step(&input, &partial, 0).await.is_err());
    assert_eq!(fs::read(&partial).await?, b"keep");
    fs::remove_file(&partial).await?;
    fs::write(&source, b"").await?;
    let input = FileSource {
        path: source.clone(),
        stamp: file_stamp(&source).await?,
    };
    let Progress::Complete { output, sha256 } = step(&input, &partial, 0).await? else {
        anyhow::bail!("empty copy did not finish");
    };
    assert_eq!(output.bytes, 0);
    assert_eq!(sha256, digest(&source).await?);
    assert_eq!(fs::read(&partial).await?.len(), 0);
    Ok(())
}
