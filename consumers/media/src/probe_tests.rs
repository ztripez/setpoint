use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use setpoint::{Action, Reconciler, ResourceId};
use tokio::fs;

use super::*;

pub(super) async fn audio(path: &Path, title: &str) -> anyhow::Result<()> {
    let result = tokio::process::Command::new("ffmpeg")
        .args([
            "-nostdin",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=8000",
            "-t",
            "0.125",
            "-ac",
            "1",
            "-c:a",
            "pcm_s16le",
            "-metadata",
        ])
        .arg(format!("title={title}"))
        .arg("-y")
        .arg(path)
        .output()
        .await?;
    anyhow::ensure!(
        result.status.success(),
        "ffmpeg fixture failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    Ok(())
}

#[cfg(unix)]
pub(super) async fn script(directory: &Path, name: &str, body: &str) -> anyhow::Result<PathBuf> {
    use std::os::unix::fs::PermissionsExt;
    let path = directory.join(name);
    fs::write(
        &path,
        format!("#!/bin/sh\nset -eu\ndir=$(dirname \"$0\")\n{body}\n"),
    )
    .await?;
    fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).await?;
    Ok(path)
}

async fn ready_library(directory: &Path) -> anyhow::Result<(Library, ResourceId)> {
    let source = directory.join("source.wav");
    audio(&source, "First title").await?;
    let state = directory.join("state");
    let library = Library::open(&state).await?;
    let item = library.add(&source, "track.wav".into()).await?;
    let job = tests::create_job(&library, item.metadata.uid).await?;
    tests::finish_job(&state, job).await?;
    tests::item_step(&library, item.metadata.uid).await?;
    Ok((library, item.metadata.uid))
}

async fn step(library: &Library, uid: ResourceId) -> Result<Action, Error> {
    probe::ProbeController {
        items: library.items.clone(),
        jobs: library.jobs.clone(),
        files: library.files.clone(),
        provider: library.provider.clone(),
    }
    .reconcile(
        library
            .probes
            .get(uid)
            .await?
            .ok_or(StoreError::NotFound(uid))?,
        library.probes.clone(),
    )
    .await
}

async fn wait_probe(library: &Library, title: &str) -> anyhow::Result<Resource<MediaProbe>> {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            for resource in library.probes().await? {
                if matches!(&resource.status.data, ProbeStatus::Ready { metadata, .. } if metadata.format.tags.get("title").is_some_and(|value| value == title)) {
                    return Ok(resource);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await?
}

#[tokio::test]
async fn live_metadata_refreshes_after_import_changes_and_disappears_with_item()
-> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("source.wav");
    audio(&source, "First title").await?;
    let library = Arc::new(Library::open(dir.path().join("state")).await?);
    let item = library.add(&source, "audio.wav".into()).await?;
    let request = library.probe(item.metadata.uid).await?;
    assert_eq!(
        step(&library, request.metadata.uid).await?,
        Action::RequeueAfter(Duration::from_secs(1))
    );
    assert_eq!(library.probes().await?[0].status.data, ProbeStatus::Waiting);
    let stop = CancellationToken::new();
    let app = library.clone();
    let shutdown = stop.clone();
    let runtime = tokio::spawn(async move { app.run(shutdown).await });
    let outcome = async {
        let first = wait_probe(&library, "First title").await?;
        let ProbeStatus::Ready { metadata, .. } = first.status.data else {
            anyhow::bail!("ready");
        };
        assert_eq!(metadata.format.format_name, "wav");
        assert_eq!(metadata.format.duration.as_deref(), Some("0.125000"));
        assert_eq!(metadata.streams[0].codec_name.as_deref(), Some("pcm_s16le"));
        assert_eq!(metadata.streams[0].sample_rate.as_deref(), Some("8000"));
        assert_eq!(metadata.streams[0].channels, Some(1));
        // Source mutation preserves item generation but creates new imported bytes.
        audio(&source, "A longer replacement title").await?;
        let second = wait_probe(&library, "A longer replacement title").await?;
        assert_eq!(second.metadata.uid, request.metadata.uid);
        assert!(matches!(
            second.status.data,
            ProbeStatus::Ready {
                input: ProbeInput {
                    item_generation: 1,
                    ..
                },
                ..
            }
        ));
        library
            .set(item.metadata.uid, &source, "renamed.wav".into())
            .await?;
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if matches!(
                    library.probes().await?[0].status.data,
                    ProbeStatus::Ready {
                        input: ProbeInput {
                            item_generation: 2,
                            ..
                        },
                        ..
                    }
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        library.delete(item.metadata.uid).await?;
        tokio::time::timeout(Duration::from_secs(8), async {
            while !library.probes().await?.is_empty() || !library.items().await?.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    stop.cancel();
    runtime.await??;
    outcome
}

#[tokio::test]
async fn ready_metadata_survives_reopen_without_running_provider_again() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (library, item) = ready_library(dir.path()).await?;
    let request = library.probe(item).await?;
    step(&library, request.metadata.uid).await?;
    let expected = library.probes().await?[0].clone();
    assert!(matches!(expected.status.data, ProbeStatus::Ready { .. }));
    drop(library);
    let library = Library::open(dir.path().join("state"))
        .await?
        .with_ffprobe(dir.path().join("missing"));
    step(&library, request.metadata.uid).await?;
    assert_eq!(library.probes().await?, vec![expected]);
    library.unprobe(request.metadata.uid).await?;
    assert_eq!(library.probes().await?.len(), 0);
    assert_eq!(library.items().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn unavailable_provider_is_visible_and_retry_recovers_after_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (library, item) = ready_library(dir.path()).await?;
    let library = library.with_ffprobe(dir.path().join("absent-ffprobe"));
    let request = library.probe(item).await?;
    assert!(step(&library, request.metadata.uid).await.is_err());
    assert!(matches!(
        library.probes().await?[0].status.data,
        ProbeStatus::Blocked { .. }
    ));
    assert!(matches!(
        library.items().await?[0].status.data,
        MediaStatus::Ready { .. }
    ));
    drop(library);
    let library = Library::open(dir.path().join("state")).await?;
    step(&library, request.metadata.uid).await?;
    assert!(matches!(
        library.probes().await?[0].status.data,
        ProbeStatus::Ready { .. }
    ));
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn intent_changed_during_inspection_discards_results_and_restart_repeats_running_work()
-> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (library, item) = ready_library(dir.path()).await?;
    let fake = script(dir.path(), "gated", "printf x > \"$dir/started\"\nwhile [ ! -f \"$dir/release\" ]; do sleep 0.01; done\nprintf '%s' '{\"program_version\":{\"version\":\"fixture\"},\"format\":{\"format_name\":\"wav\"},\"streams\":[]}'").await?;
    let library = Arc::new(library.with_ffprobe(&fake));
    let request = library.probe(item).await?;
    let app = library.clone();
    let task = tokio::spawn(async move { step(&app, request.metadata.uid).await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !dir.path().join("started").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(matches!(
        library.probes().await?[0].status.data,
        ProbeStatus::Running { .. }
    ));
    library
        .set(item, &dir.path().join("source.wav"), "different.wav".into())
        .await?;
    fs::write(dir.path().join("release"), b"").await?;
    task.await??;
    assert_eq!(library.probes().await?[0].status.data, ProbeStatus::Waiting);
    // Stored Running describes interrupted work, never a completed observation.
    let mut resource = library.probes().await?[0].clone();
    let prior_item = library.items.get(item).await?.context("item")?;
    library
        .items
        .mutate(
            item,
            prior_item.metadata.revision,
            Mutation::Spec(MediaItem {
                source: dir.path().join("source.wav"),
                file_name: "track.wav".into(),
            }),
        )
        .await?;
    resource.status.data = ProbeStatus::Running {
        input: ProbeInput {
            item_generation: 1,
            import_job: ResourceId::nil(),
            path: PathBuf::from("/obsolete"),
            file: SourceStamp {
                bytes: 0,
                modified: std::time::UNIX_EPOCH,
            },
        },
    };
    library
        .probes
        .mutate(
            resource.metadata.uid,
            resource.metadata.revision,
            Mutation::Status(resource.status),
        )
        .await?;
    let current_item = library.items.get(item).await?.context("item")?;
    // Let the real controllers reconstruct import and probe work from persisted state.
    drop(library);
    let library = Arc::new(Library::open(dir.path().join("state")).await?);
    let stop = CancellationToken::new();
    let app = library.clone();
    let shutdown = stop.clone();
    let runtime = tokio::spawn(async move { app.run(shutdown).await });
    let result = wait_probe(&library, "First title").await;
    stop.cancel();
    runtime.await??;
    let ready = result?;
    assert!(
        matches!(ready.status.data, ProbeStatus::Ready { input, .. } if input.item_generation == current_item.metadata.generation)
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn repeated_provider_failure_respects_backoff() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (library, item) = ready_library(dir.path()).await?;
    let fake = script(
        dir.path(),
        "failure",
        "printf x >> \"$dir/attempts\"\nprintf 'unsupported input' >&2\nexit 1",
    )
    .await?;
    let library = Arc::new(library.with_ffprobe(fake));
    library.probe(item).await?;
    let stop = CancellationToken::new();
    let app = library.clone();
    let shutdown = stop.clone();
    let runtime = tokio::spawn(async move { app.run(shutdown).await });
    let result = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if matches!(
                library.probes().await?[0].status.data,
                ProbeStatus::Blocked { .. }
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        let attempts = fs::read(dir.path().join("attempts")).await?;
        anyhow::ensure!(
            attempts.len() <= 2,
            "failure notifications defeated backoff: {} attempts",
            attempts.len()
        );
        Ok::<_, anyhow::Error>(())
    })
    .await;
    stop.cancel();
    runtime.await??;
    result??;
    Ok(())
}
