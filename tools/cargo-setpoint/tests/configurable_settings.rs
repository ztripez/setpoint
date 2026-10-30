//! Real guest build, protocol discovery, durable admission, and dependency execution.
use anyhow::{Context, Result, ensure};
use reqwest::Client;
use serde_json::{Value, json};
use setpoint::CancellationToken;
use setpoint_daemon::Daemon;
use setpoint_module::{COMPONENT_FILE, MANIFEST_FILE, Manifest};
use std::{
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle};

#[path = "../../../extensions/wasm/tests/support/mod.rs"]
mod support;

const SETTINGS_KIND: &str = "setpoint/ModuleSettings.v1alpha1";
const INVOCATION_KIND: &str = "setpoint/Invocation.v1alpha1";
struct Server {
    url: String,
    stop: CancellationToken,
    running: JoinHandle<Result<(), setpoint_daemon::Error>>,
}
impl Server {
    async fn start(db: &Path, bundle: &Path) -> Result<Self> {
        let daemon = tokio::time::timeout(
            Duration::from_secs(30),
            Daemon::open(db, vec![("formatter".into(), bundle.to_path_buf())]),
        )
        .await
        .context("daemon startup deadline")??;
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
    fn resources(&self, kind: &str) -> String {
        format!("{}/api/v1/resources?kind={kind}", self.url)
    }
    fn resource(&self, kind: &str, uid: &str) -> String {
        format!("{}/api/v1/resources/{uid}?kind={kind}", self.url)
    }
}

fn build_bundle(root: &Path, features: &[&str]) -> Result<PathBuf> {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_cargo-setpoint"));
    command
        .current_dir(&workspace)
        .args([
            "build",
            "--offline",
            "--manifest-path",
            "consumers/configurable-text/guest/Cargo.toml",
            "--out-dir",
        ])
        .arg(root);
    if !features.is_empty() {
        command.args(["--features", &features.join(",")]);
    }
    let output = command.output()?;
    ensure!(
        output.status.success(),
        "guest build failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(PathBuf::from(String::from_utf8(output.stdout)?.trim()))
}

async fn read(client: &Client, url: &str) -> Result<Value> {
    Ok(client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}
async fn observed(client: &Client, url: &str, settings_revision: u64) -> Result<Value> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let value = read(client, url).await?;
            if value["status"]["data"]["phase"] == "ready"
                && value["status"]["data"]["settings"]["revision"] == settings_revision
            {
                return Ok(value);
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await?
}

#[test]
fn guest_settings_are_discovered_admitted_persisted_and_reconcile_existing_invocations()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let bundle = build_bundle(root.path(), &[])?;
    let manifest: Manifest = serde_json::from_slice(&std::fs::read(bundle.join(MANIFEST_FILE))?)?;
    assert_eq!(
        manifest
            .settings
            .as_ref()
            .context("settings opt-in")?
            .format_version,
        1
    );
    tokio::runtime::Runtime::new()?.block_on(exercise(
        root.path(),
        &bundle,
        &manifest.component.sha256,
    ))
}

async fn exercise(root: &Path, bundle: &Path, digest: &str) -> Result<()> {
    let db = root.join("state.sqlite");
    let server = Server::start(&db, bundle).await?;
    let client = Client::builder().timeout(Duration::from_secs(30)).build()?;
    let definition = discovered_definition(&client, &server, digest).await?;
    let mut spec = definition["template"].clone();
    let created: Value = client
        .post(server.resources(SETTINGS_KIND))
        .json(&json!({"spec":spec,"name":"Work labels"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let uid = created["metadata"]["uid"]
        .as_str()
        .context("settings uid")?;
    let settings_url = server.resource(SETTINGS_KIND, uid);
    rejects_invalid(&client, &server, &spec, uid).await?;
    assert_eq!(
        read(&client, &server.resources(SETTINGS_KIND))
            .await?
            .as_array()
            .context("settings list")?
            .len(),
        1
    );
    let effective = read(
        &client,
        &format!(
            "{}/api/v1/settings/effective?definition={}&uid={uid}",
            server.url,
            definition["id"].as_str().context("definition id")?
        ),
    )
    .await?;
    assert_eq!(effective["revision"], 1);
    assert_eq!(effective["fields"][0]["value"], "Note: ");
    assert_eq!(effective["fields"][0]["source"]["reference"]["uid"], uid);
    let invocation_spec = json!({"module":"formatter","sha256":digest,"input":b"hi","settings":{"kind":SETTINGS_KIND,"uid":uid}});
    let invocation: Value = client
        .post(server.resources(INVOCATION_KIND))
        .json(&json!({"spec":invocation_spec}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let invocation_uid = invocation["metadata"]["uid"]
        .as_str()
        .context("invocation uid")?;
    let invocation_url = server.resource(INVOCATION_KIND, invocation_uid);
    let initial = observed(&client, &invocation_url, 1).await?;
    assert_eq!(initial["status"]["data"]["output"], json!(b"Note: hi"));
    spec["values"] = json!({"prefix":"Hey: ","uppercase":true});
    let updated: Value = client
        .put(&settings_url)
        .json(&json!({"spec":spec,"expected_revision":1}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(updated["metadata"]["revision"], 2);
    let current = observed(&client, &invocation_url, 2).await?;
    assert_eq!(current["status"]["data"]["output"], json!(b"Hey: HI"));
    assert_eq!(current["metadata"]["generation"], 1);
    assert_eq!(
        client
            .put(&settings_url)
            .json(&json!({"spec":spec,"expected_revision":1}))
            .send()
            .await?
            .status(),
        409
    );
    assert_eq!(
        read(&client, &settings_url).await?["metadata"]["revision"],
        2
    );
    server.close().await?;
    let server = Server::start(&db, bundle).await?;
    assert_eq!(
        read(&client, &server.resource(SETTINGS_KIND, uid)).await?["spec"],
        spec
    );
    assert_eq!(
        observed(
            &client,
            &server.resource(INVOCATION_KIND, invocation_uid),
            2
        )
        .await?,
        current
    );
    server.close().await?;
    changed_digest_blocks_ready(root, &db, &client, uid, invocation_uid, &spec).await
}

async fn discovered_definition(client: &Client, server: &Server, digest: &str) -> Result<Value> {
    let definitions = read(client, &format!("{}/api/v1/settings", server.url)).await?;
    let definition = definitions[0].clone();
    assert_eq!(definition["title"], "Text formatter");
    assert_eq!(definition["kind"], SETTINGS_KIND);
    assert_eq!(
        definition["groups"][0]["fields"][0]["path"],
        "/values/prefix"
    );
    assert_eq!(definition["template"]["sha256"], digest);
    Ok(definition)
}

async fn rejects_invalid(client: &Client, server: &Server, spec: &Value, uid: &str) -> Result<()> {
    for (field, value, diagnostic) in [
        ("/values/uppercase", json!("yes"), "boolean"),
        ("/values/prefix", json!("   "), "visible character"),
        ("/sha256", json!("00"), "digest"),
    ] {
        let mut invalid = spec.clone();
        *invalid.pointer_mut(field).context("field")? = value;
        let response = client
            .post(server.resources(SETTINGS_KIND))
            .json(&json!({"spec":invalid}))
            .send()
            .await?;
        assert_eq!(response.status(), 422);
        let body = response.text().await?;
        assert!(body.contains(diagnostic), "{body}");
    }
    let mut extra = spec.clone();
    extra["values"]["unrecognized"] = json!(true);
    assert_eq!(
        client
            .post(server.resources(SETTINGS_KIND))
            .json(&json!({"spec":extra}))
            .send()
            .await?
            .status(),
        422
    );
    let framed = client
        .post(server.resources(INVOCATION_KIND))
        .json(&json!({"spec":{
            "module":"formatter","sha256":spec["sha256"],"input":vec![65;65536],
            "settings":{"kind":SETTINGS_KIND,"uid":uid}
        }}))
        .send()
        .await?;
    assert_eq!(framed.status(), 422);
    assert!(framed.text().await?.contains("protocol payload limit"));
    // A settings-aware module must never silently execute with invented defaults.
    assert_eq!(
        client
            .post(server.resources(INVOCATION_KIND))
            .json(&json!({"spec":{"module":"formatter","sha256":spec["sha256"],"input":[]}}))
            .send()
            .await?
            .status(),
        422
    );
    Ok(())
}

async fn changed_digest_blocks_ready(
    root: &Path,
    db: &Path,
    client: &Client,
    settings_uid: &str,
    invocation_uid: &str,
    spec: &Value,
) -> Result<()> {
    let replacement = root.join("replacement");
    std::fs::create_dir(&replacement)?;
    let file = support::component(&replacement, "fixture", "", b"wrong", false)?;
    let bytes = std::fs::read(&file)?;
    let manifest = Manifest::from_component("replacement".into(), "1.0.0".parse()?, &bytes);
    std::fs::rename(file, replacement.join(COMPONENT_FILE))?;
    std::fs::write(
        replacement.join(MANIFEST_FILE),
        serde_json::to_vec(&manifest)?,
    )?;
    let server = Server::start(db, &replacement).await?;
    let url = server.resource(INVOCATION_KIND, invocation_uid);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let value = read(client, &url).await?;
            if value["status"]["data"]["phase"] == "blocked" {
                assert!(
                    value["status"]["data"]["message"]
                        .as_str()
                        .context("blocked message")?
                        .contains("digest")
                );
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await??;
    assert_eq!(
        client
            .put(server.resource(SETTINGS_KIND, settings_uid))
            .json(&json!({"spec":spec,"expected_revision":2}))
            .send()
            .await?
            .status(),
        422
    );
    server.close().await?;
    Ok(())
}

#[test]
fn required_fields_without_package_defaults_are_completed_by_the_operator() -> Result<()> {
    let root = tempfile::tempdir()?;
    let bundle = build_bundle(root.path(), &["operator-prefix"])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let server = Server::start(&root.path().join("operator.sqlite"), &bundle).await?;
        let client = Client::builder().timeout(Duration::from_secs(30)).build()?;
        let definitions = read(&client, &format!("{}/api/v1/settings", server.url)).await?;
        let mut spec = definitions[0]["template"].clone();
        assert!(spec["values"].get("prefix").is_none());
        assert_eq!(
            client
                .post(server.resources(SETTINGS_KIND))
                .json(&json!({"spec":spec}))
                .send()
                .await?
                .status(),
            422
        );
        spec["values"]["prefix"] = json!("Authored by operator: ");
        let created: Value = client
            .post(server.resources(SETTINGS_KIND))
            .json(&json!({"spec":spec}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(created["spec"], spec);
        server.close().await?;
        Ok(())
    })
}
