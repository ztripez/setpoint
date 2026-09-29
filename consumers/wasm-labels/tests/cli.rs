//! Exercise native ffprobe, a real component, live replacement, and process restart.
use anyhow::{Context, ensure};
use setpoint::Resource;
use setpoint_wasm_labels::{LabelRequest, LabelStatus};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::process::Command;

fn component(name: &str) -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    std::env::var_os("CARGO_TARGET_DIR")
        .map_or_else(|| root.join("target"), PathBuf::from)
        .join("wasm-components")
        .join(format!("{name}.wasm"))
}

async fn cli(database: &Path, args: &[&str]) -> anyhow::Result<String> {
    let output = Command::new(env!("CARGO_BIN_EXE_setpoint-wasm-labels"))
        .arg(database)
        .args(args)
        .kill_on_drop(true)
        .output()
        .await?;
    ensure!(
        output.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

async fn wait_label(database: &Path, expected: &str) -> anyhow::Result<Resource<LabelRequest>> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let resources: Vec<Resource<LabelRequest>> = serde_json::from_str(&cli(database, &["show"]).await?)?;
            let resource = resources.into_iter().next().context("missing request")?;
            if resource.status.observed_generation == resource.metadata.generation
                && matches!(&resource.status.data, LabelStatus::Ready { label, .. } if label == expected) {
                return Ok(resource);
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }).await?
}

#[tokio::test]
async fn ffprobe_live_replacement_and_killed_process_recovery() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let media = directory.path().join("song.flac");
    let database = directory.path().join("state.sqlite");
    let output = Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "anullsrc",
            "-t",
            "0.1",
            "-metadata",
            "artist=Massive Attack",
            "-metadata",
            "title=Teardrop",
        ])
        .arg(&media)
        .kill_on_drop(true)
        .output()
        .await?;
    ensure!(
        output.status.success(),
        "ffmpeg: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let artist = component("artist-first");
    let title = component("title-first");
    let uid = cli(
        &database,
        &[
            "add",
            artist.to_str().context("component path")?,
            media.to_str().context("media path")?,
        ],
    )
    .await?;
    let mut running = Command::new(env!("CARGO_BIN_EXE_setpoint-wasm-labels"))
        .arg(&database)
        .arg("run")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let first = wait_label(&database, "Massive Attack — Teardrop").await?;
    assert_eq!(first.metadata.uid.to_string(), uid);
    cli(
        &database,
        &["replace", &uid, title.to_str().context("component path")?],
    )
    .await?;
    let replaced = wait_label(&database, "Teardrop — Massive Attack").await?;
    assert_eq!(replaced.metadata.generation, 2);
    assert_ne!(replaced.spec.sha256, first.spec.sha256);
    running.kill().await?;

    // Change intent while stopped; recovery must observe this latest generation.
    cli(
        &database,
        &["replace", &uid, artist.to_str().context("component path")?],
    )
    .await?;
    let mut restarted = Command::new(env!("CARGO_BIN_EXE_setpoint-wasm-labels"))
        .arg(&database)
        .arg("run")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let recovered = wait_label(&database, "Massive Attack — Teardrop").await?;
    assert_eq!(recovered.metadata.uid.to_string(), uid);
    assert_eq!(recovered.metadata.generation, 3);
    cli(&database, &["delete", &uid]).await?;
    assert_eq!(cli(&database, &["show"]).await?, "[]");
    restarted.kill().await?;
    assert!(media.is_file());
    assert!(artist.is_file());
    assert!(title.is_file());
    Ok(())
}
