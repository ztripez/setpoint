//! Real TCP, SQLite, component execution, and restart contracts.

#![cfg(feature = "sqlite")]
use anyhow::{Context, Result};
use futures::StreamExt;
use reqwest::Client;
use serde_json::{Value, json};
use setpoint::{CancellationToken, ResourceSpec};
use setpoint_daemon::{Daemon, Invocation};
use setpoint_module::{COMPONENT_FILE, MANIFEST_FILE, Manifest};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle};

#[path = "../../extensions/wasm/tests/support/mod.rs"]
mod support;

fn bundle(root: &Path, name: &str, body: &str, output: &[u8]) -> Result<(PathBuf, String)> {
    let path = root.join(name);
    std::fs::create_dir(&path)?;
    let file = support::component(&path, "fixture", body, output, false)?;
    let bytes = std::fs::read(&file)?;
    let manifest = Manifest::from_component(name.into(), "1.0.0".parse()?, &bytes);
    std::fs::rename(file, path.join(COMPONENT_FILE))?;
    std::fs::write(path.join(MANIFEST_FILE), serde_json::to_vec(&manifest)?)?;
    Ok((path, manifest.component.sha256))
}
struct Server {
    url: String,
    stop: CancellationToken,
    running: JoinHandle<Result<(), setpoint_daemon::Error>>,
}
impl Server {
    async fn start(database: &Path, entries: Vec<(String, PathBuf)>) -> Result<Self> {
        let daemon = Daemon::open(database, entries).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let stop = CancellationToken::new();
        let running =
            tokio::spawn(daemon.serve(listener, setpoint_server::Options::default(), stop.clone()));
        Ok(Self { url, stop, running })
    }
    async fn close(self) -> Result<()> {
        self.stop.cancel();
        tokio::time::timeout(Duration::from_secs(5), self.running).await???;
        Ok(())
    }
    fn resources(&self) -> String {
        format!("{}/api/v1/resources?kind={}", self.url, Invocation::KIND)
    }
    fn resource(&self, uid: &str) -> String {
        format!(
            "{}/api/v1/resources/{uid}?kind={}",
            self.url,
            Invocation::KIND
        )
    }
}
async fn phase(client: &Client, url: &str, wanted: &str) -> Result<Value> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let value: Value = client
                .get(url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            if value["status"]["data"]["phase"] == wanted {
                return Ok(value);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}
#[tokio::test]
async fn invocation_results_sse_conflicts_and_history_survive_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("state.sqlite");
    let (bundle, digest) = bundle(dir.path(), "ok", "", b"hello")?;
    let entries = vec![("hello".into(), bundle.clone())];
    let server = Server::start(&db, entries.clone()).await?;
    assert!(Daemon::open(&db, entries.clone()).await.is_err());
    let client = Client::new();
    let mut events = client
        .get(format!("{}/api/v1/events", server.url))
        .send()
        .await?
        .error_for_status()?
        .bytes_stream();
    let initial = events.next().await.context("initial SSE")??;
    assert!(std::str::from_utf8(&initial)?.contains("event: resync"));
    let spec = json!({"module":"hello","sha256":digest,"input":[65]});
    let created: Value = client
        .post(server.resources())
        .json(&json!({"spec":spec}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let uid = created["metadata"]["uid"].as_str().context("uid")?;
    let url = server.resource(uid);
    let ready = phase(&client, &url, "ready").await?;
    assert_eq!(ready["status"]["data"]["output"], json!(b"hello"));
    assert_eq!(
        ready["status"]["observed_generation"],
        ready["metadata"]["generation"]
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(chunk) = events.next().await {
            if std::str::from_utf8(&chunk?)?.contains("event: invalidate") {
                return Ok::<_, anyhow::Error>(());
            }
        }
        anyhow::bail!("event stream ended before invalidation");
    })
    .await??;
    assert_eq!(
        client
            .put(&url)
            .json(&json!({"spec":spec,"expected_revision":1}))
            .send()
            .await?
            .status(),
        409
    );
    // Keep SSE open while shutting down: it must not hold graceful shutdown hostage.
    server.close().await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        while events.next().await.is_some() {}
    })
    .await?;
    let server = Server::start(&db, entries).await?;
    let url = server.resource(uid);
    let recovered = phase(&client, &url, "ready").await?;
    assert_eq!(recovered, ready);
    let mut changed = spec;
    changed["input"] = json!([66]);
    let updated: Value = client
        .put(&url)
        .json(&json!({"spec":changed,"expected_revision":ready["metadata"]["revision"]}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(updated["metadata"]["generation"], 2);
    // A previous ready result is stale until the controller observes generation 2.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let value = phase(&client, &url, "ready").await?;
            if value["status"]["observed_generation"] == 2 {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    let history: Value = client
        .get(format!(
            "{}/api/v1/history?kind={}&uid={uid}",
            server.url,
            Invocation::KIND
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let events = history["events"].as_array().context("events")?;
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| event["reason"] == "Succeeded"));
    server.close().await?;
    Ok(())
}
#[tokio::test]
async fn traps_and_changed_component_bytes_remain_visible_and_do_not_spin() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("state.sqlite");
    let (trap, digest) = bundle(dir.path(), "trap", "unreachable", b"")?;
    let server = Server::start(&db, vec![("trap".into(), trap.clone())]).await?;
    let client = Client::new();
    let created: Value = client
        .post(server.resources())
        .json(&json!({"spec":{"module":"trap","sha256":digest,"input":[]}}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let uid = created["metadata"]["uid"].as_str().context("uid")?;
    let blocked = phase(&client, &server.resource(uid), "blocked").await?;
    assert_eq!(blocked["status"]["observed_generation"], 0);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let history: Value = client
        .get(format!(
            "{}/api/v1/history?kind={}",
            server.url,
            Invocation::KIND
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(history["events"].as_array().context("events")?.len(), 1);
    assert_eq!(history["events"][0]["reason"], "Failed");
    server.close().await?;
    // Changing the configured alias cannot retarget a persisted digest pin.
    let (replacement, _) = bundle(dir.path(), "replacement", "", b"wrong")?;
    let server = Server::start(&db, vec![("trap".into(), replacement)]).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let value = phase(&client, &server.resource(uid), "blocked").await?;
            if value["status"]["data"]["message"]
                .as_str()
                .is_some_and(|s| s.contains("digest"))
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await??;
    server.close().await?;
    std::fs::write(trap.join(COMPONENT_FILE), b"corrupt")?;
    assert!(
        Daemon::open(&db, vec![("trap".into(), trap)])
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn catalog_admission_and_live_tampering_preserve_digest_identity() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("state.sqlite");
    let (bundle, digest) = bundle(dir.path(), "ok", "", b"hello")?;
    let server = Server::start(&db, vec![("hello".into(), bundle.clone())]).await?;
    let client = Client::new();
    let catalog: Value = client
        .get(format!("{}/api/v1/modules", server.url))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(catalog[0]["manifest"]["component"]["sha256"], digest);
    assert!(
        !catalog
            .to_string()
            .contains(&bundle.to_string_lossy().to_string())
    );
    for rejected in [
        json!({"module":"absent","sha256":digest,"input":[]}),
        json!({"module":"hello","sha256":"00","input":[]}),
        json!({"module":"hello","sha256":digest,"input":vec![0;65537]}),
    ] {
        assert_eq!(
            client
                .post(server.resources())
                .json(&json!({"spec":rejected}))
                .send()
                .await?
                .status(),
            422
        );
    }

    // Even after startup, replacing executable bytes must never run an unpinned module.
    std::fs::write(bundle.join(COMPONENT_FILE), b"tampered")?;
    let created: Value = client
        .post(server.resources())
        .json(&json!({"spec":{"module":"hello","sha256":digest,"input":[]}}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let uid = created["metadata"]["uid"].as_str().context("uid")?;
    let blocked = phase(&client, &server.resource(uid), "blocked").await?;
    assert!(
        blocked["status"]["data"]["message"]
            .as_str()
            .context("diagnostic")?
            .contains("digest")
    );
    server.close().await?;
    Ok(())
}

#[cfg(unix)]
async fn process(
    database: &Path,
    bundle: &Path,
    ui: &Path,
) -> Result<(tokio::process::Child, String)> {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_setpoint-daemon"))
        .arg("--database")
        .arg(database)
        .args(["--listen", "127.0.0.1:0", "--module"])
        .arg(format!("hello={}", bundle.display()))
        .arg("--ui")
        .arg(ui)
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(child.stdout.take().context("stdout")?).lines();
    let url = tokio::time::timeout(Duration::from_secs(10), lines.next_line())
        .await??
        .context("daemon URL")?;
    Ok((child, url))
}
#[cfg(unix)]
#[tokio::test]
async fn process_kill_recovers_pending_work_and_sigterm_drains_sse() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("state.sqlite");
    let (bundle, digest) = bundle(dir.path(), "ok", "", b"hello")?;
    // Kill after an acknowledged HTTP write. Recovery must converge whether
    // execution committed before the kill or the resource was still pending.
    std::fs::write(dir.path().join("index.html"), "<main>Daemon UI</main>")?;
    let (mut child, url) = process(&db, &bundle, dir.path()).await?;
    let client = Client::new();
    let created: Value = client
        .post(format!("{url}/api/v1/resources?kind={}", Invocation::KIND))
        .json(&json!({"spec":{"module":"hello","sha256":digest,"input":[]}}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    child.kill().await?;
    let (mut child, url) = process(&db, &bundle, dir.path()).await?;
    let uid = created["metadata"]["uid"].as_str().context("uid")?;
    let ready = phase(
        &client,
        &format!("{url}/api/v1/resources/{uid}?kind={}", Invocation::KIND),
        "ready",
    )
    .await?;
    assert_eq!(ready["status"]["data"]["output"], json!(b"hello"));
    let mut events = client
        .get(format!("{url}/api/v1/events"))
        .send()
        .await?
        .error_for_status()?
        .bytes_stream();
    events.next().await.context("SSE connected")??;
    assert_eq!(
        client
            .get(format!("{url}/library"))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?,
        "<main>Daemon UI</main>"
    );
    let missing = client.get(format!("{url}/api/missing")).send().await?;
    assert_eq!(missing.status(), 404);
    assert_eq!(missing.json::<Value>().await?["error"]["code"], "not_found");
    let pid = child.id().context("live daemon")?;
    let signal = tokio::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .await?;
    assert!(signal.success());
    assert!(
        tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await??
            .success()
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while events.next().await.is_some() {}
    })
    .await?;
    // A clean exit releases database ownership as well.
    drop(Daemon::open(&db, vec![("hello".into(), bundle)]).await?);
    Ok(())
}
