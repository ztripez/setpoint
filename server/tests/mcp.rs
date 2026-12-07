//! Built-in MCP uses the same admission, stores, browser policy, and shutdown as REST.

#![cfg(feature = "mcp")]

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
    response::Response,
};
use http_body_util::BodyExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setpoint::{
    CancellationToken, Event, EventLevel, MemoryStore, Mutation, ResourceId, ResourceSpec, Store,
    async_trait,
};
use setpoint_server::{Admission, Error, Options, Registry, router};
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};
use tower::ServiceExt;

const HOST: &str = "127.0.0.1:3080";
const ACCEPT: &str = "application/json, text/event-stream";
const SELECT: &str = "/api/v1/resources?kind=mcp-note";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Note {
    text: String,
}

impl ResourceSpec for Note {
    const KIND: &'static str = "mcp-note";
    type Status = ();
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
    dropped: Notify,
}

struct PendingAdmission(Arc<Gate>);

impl Drop for PendingAdmission {
    fn drop(&mut self) {
        self.0.dropped.notify_one();
    }
}

struct Normalize(Arc<Gate>);

#[async_trait]
impl Admission<Note> for Normalize {
    async fn prepare(&self, mut note: Note) -> Result<Note, Error> {
        if note.text == "hold" {
            let _pending = PendingAdmission(self.0.clone());
            self.0.entered.notify_one();
            self.0.release.notified().await;
        }
        note.text = note.text.trim().to_owned();
        if note.text.is_empty() {
            return Err(Error::Invalid("note must not be blank".into()));
        }
        Ok(note)
    }
}

struct Fixture {
    app: Router,
    store: Arc<MemoryStore<Note>>,
    shutdown: CancellationToken,
    gate: Arc<Gate>,
    _ui: tempfile::TempDir,
}

async fn setup(allow_any_host: bool) -> Result<Fixture> {
    let store = Arc::new(MemoryStore::new()?);
    let gate = Arc::new(Gate::default());
    let mut registry = Registry::default();
    registry.register(
        store.clone(),
        "Canonical admitted note",
        Normalize(gate.clone()),
    )?;
    let ui = tempfile::tempdir()?;
    tokio::fs::write(ui.path().join("index.html"), "MCP frontend").await?;
    let shutdown = CancellationToken::new();
    let app = router(
        registry,
        HOST.parse()?,
        Options {
            allow_any_host,
            ui_directory: Some(ui.path().to_owned()),
            ..Options::default()
        },
        shutdown.clone(),
    )
    .await?;
    Ok(Fixture {
        app,
        store,
        shutdown,
        gate,
        _ui: ui,
    })
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Body,
) -> Result<Response> {
    let mut request = Request::builder().method(method).uri(path);
    for (key, value) in headers {
        request = request.header(*key, *value);
    }
    Ok(app.clone().oneshot(request.body(body)?).await?)
}

async fn json_body(response: Response) -> Result<Value> {
    let bytes = response.into_body().collect().await?.to_bytes();
    Ok(serde_json::from_slice(&bytes)?)
}

fn message(method: &str, params: Value) -> Value {
    let mut request = json!({"jsonrpc":"2.0", "id":1, "method":method});
    request["params"] = params;
    request
}

async fn rpc(app: &Router, method: &str, params: Value) -> Result<Value> {
    let response = send(
        app,
        "POST",
        "/mcp",
        &[
            ("host", HOST),
            ("content-type", "application/json"),
            ("accept", ACCEPT),
            ("mcp-protocol-version", "2025-06-18"),
        ],
        Body::from(message(method, params).to_string()),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert!(!response.headers().contains_key("mcp-session-id"));
    let reply = json_body(response).await?;
    assert_eq!(reply["jsonrpc"], "2.0");
    assert_eq!(reply["id"], 1);
    Ok(reply)
}

async fn invoke(app: &Router, name: &str, arguments: Value) -> Result<Value> {
    rpc(
        app,
        "tools/call",
        json!({"name":name,"arguments":arguments}),
    )
    .await
}

fn output(reply: &Value) -> Result<Value> {
    assert!(reply.get("error").is_none(), "protocol failure: {reply}");
    assert_eq!(reply["result"]["isError"], false, "tool failed: {reply}");
    reply["result"]
        .get("structuredContent")
        .cloned()
        .context("successful tool reply omitted structuredContent")
}

fn error_code(reply: &Value, expected: &str) {
    assert!(
        reply.get("error").is_none(),
        "unexpected protocol error: {reply}"
    );
    assert_eq!(
        reply["result"]["isError"], true,
        "failure was hidden: {reply}"
    );
    assert_eq!(
        reply["result"]["structuredContent"]["error"]["code"],
        expected
    );
    assert!(reply["result"]["structuredContent"]["error"]["message"].is_string());
    assert!(
        !reply["result"]["content"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
}

async fn rest(app: &Router, method: &str, path: &str, input: Value) -> Result<Response> {
    send(
        app,
        method,
        path,
        &[("host", HOST), ("content-type", "application/json")],
        Body::from(input.to_string()),
    )
    .await
}

#[tokio::test]
async fn discovery_exposes_the_registered_kind_and_canonical_schema() -> Result<()> {
    let fixture = setup(false).await?;
    let initialized = rpc(
        &fixture.app,
        "initialize",
        json!({
            "protocolVersion":"2025-06-18", "capabilities":{},
            "clientInfo":{"name":"setpoint-integration","version":"1"}
        }),
    )
    .await?;
    assert_eq!(initialized["result"]["protocolVersion"], "2025-06-18");
    assert!(initialized["result"]["capabilities"]["tools"].is_object());
    let notification = send(
        &fixture.app,
        "POST",
        "/mcp",
        &[
            ("host", HOST),
            ("content-type", "application/json"),
            ("accept", ACCEPT),
        ],
        Body::from(json!({"jsonrpc":"2.0","method":"notifications/initialized"}).to_string()),
    )
    .await?;
    assert_eq!(notification.status(), StatusCode::ACCEPTED);
    assert!(
        notification
            .into_body()
            .collect()
            .await?
            .to_bytes()
            .is_empty()
    );
    let listed = rpc(&fixture.app, "tools/list", json!({})).await?;
    let tools = listed["result"]["tools"].as_array().context("tool list")?;
    let mut names = tools
        .iter()
        .map(|tool| tool["name"].as_str().context("tool name"))
        .collect::<Result<Vec<_>>>()?;
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "setpoint_create",
            "setpoint_delete",
            "setpoint_get",
            "setpoint_history",
            "setpoint_kinds",
            "setpoint_list",
            "setpoint_schema",
            "setpoint_update"
        ]
    );
    for tool in tools {
        let name = tool["name"].as_str().context("tool name")?;
        let mutation = ["setpoint_create", "setpoint_update", "setpoint_delete"].contains(&name);
        assert_eq!(tool["annotations"]["readOnlyHint"], !mutation);
        assert_eq!(tool["annotations"]["destructiveHint"], mutation);
        assert_eq!(
            tool["annotations"]["idempotentHint"],
            name != "setpoint_create"
        );
        assert_eq!(tool["inputSchema"]["type"], "object");
        assert!(
            tool["description"]
                .as_str()
                .is_some_and(|text| !text.is_empty())
        );
        assert_eq!(tool["inputSchema"]["additionalProperties"], false);
        // JSON Schema permits omitting properties for a tool with no arguments.
        if let Some(properties) = tool["inputSchema"].get("properties") {
            let fields = properties.as_object().context("tool properties")?;
            assert!(!fields.contains_key("status"));
            assert!(!fields.contains_key("metadata"));
            assert!(!fields.contains_key("finalizers"));
        }
    }
    for (tool, args, path) in [
        ("setpoint_kinds", json!({}), "/api/v1/kinds"),
        (
            "setpoint_schema",
            json!({"kind":Note::KIND}),
            "/api/v1/schema?kind=mcp-note",
        ),
    ] {
        let actual = output(&invoke(&fixture.app, tool, args).await?)?;
        let expected = json_body(rest(&fixture.app, "GET", path, Value::Null).await?).await?;
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[tokio::test]
async fn admitted_crud_shares_rest_store_revisions_and_controller_finalizers() -> Result<()> {
    let fixture = setup(false).await?;
    let created = output(
        &invoke(
            &fixture.app,
            "setpoint_create",
            json!({"kind":Note::KIND,"spec":{"text":"  first  "},"name":"label"}),
        )
        .await?,
    )?;
    let uid: ResourceId = serde_json::from_value(created["metadata"]["uid"].clone())?;
    assert_eq!(created["spec"]["text"], "first");
    assert_eq!(created["metadata"]["name"], "label");
    let path = format!("/api/v1/resources/{uid}?kind=mcp-note");
    assert_eq!(
        created,
        json_body(rest(&fixture.app, "GET", &path, Value::Null).await?).await?
    );
    assert_eq!(
        created,
        serde_json::to_value(fixture.store.get(uid).await?.context("created note")?)?
    );
    let response = rest(
        &fixture.app,
        "PUT",
        &path,
        json!({"spec":{"text":"second"},"expected_revision":1}),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let updated = json_body(response).await?;
    assert_eq!(updated["metadata"]["generation"], 2);
    assert_eq!(
        output(
            &invoke(
                &fixture.app,
                "setpoint_get",
                json!({"kind":Note::KIND,"uid":uid})
            )
            .await?
        )?,
        updated
    );
    assert_eq!(
        output(
            &invoke(
                &fixture.app,
                "setpoint_update",
                json!({"kind":Note::KIND,"uid":uid,"expected_revision":2,"spec":{"text":"second"}})
            )
            .await?
        )?,
        updated
    );
    error_code(
        &invoke(
            &fixture.app,
            "setpoint_update",
            json!({"kind":Note::KIND,"uid":uid,"expected_revision":1,"spec":{"text":"stale"}}),
        )
        .await?,
        "revision_conflict",
    );
    let protected = fixture
        .store
        .mutate(uid, 2, Mutation::AddFinalizer("cleanup".into()))
        .await?
        .context("protected note")?;
    let deleted = output(
        &invoke(
            &fixture.app,
            "setpoint_delete",
            json!({"kind":Note::KIND,"uid":uid,"expected_revision":protected.metadata.revision}),
        )
        .await?,
    )?;
    assert!(deleted["metadata"]["deletion_timestamp"].is_string());
    assert_eq!(deleted["metadata"]["finalizers"], json!(["cleanup"]));
    let current = fixture
        .store
        .get(uid)
        .await?
        .context("finalizer retained note")?;
    fixture
        .store
        .mutate(
            uid,
            current.metadata.revision,
            Mutation::RemoveFinalizer("cleanup".into()),
        )
        .await?;
    assert!(fixture.store.get(uid).await?.is_none());
    let listed = output(&invoke(&fixture.app, "setpoint_list", json!({"kind":Note::KIND})).await?)?;
    assert_eq!(listed, json!([]));
    assert_completed_delete(&fixture.app).await?;
    Ok(())
}

async fn assert_completed_delete(app: &Router) -> Result<()> {
    let plain =
        json_body(rest(app, "POST", SELECT, json!({"spec":{"text":"plain"}})).await?).await?;
    assert_eq!(
        output(
            &invoke(
                app,
                "setpoint_delete",
                json!({"kind":Note::KIND,"uid":plain["metadata"]["uid"],"expected_revision":1})
            )
            .await?
        )?,
        Value::Null
    );
    Ok(())
}

#[tokio::test]
async fn invalid_requests_surface_errors_without_authoring_status_or_mutating() -> Result<()> {
    let fixture = setup(false).await?;
    error_code(
        &invoke(&fixture.app, "setpoint_list", json!({"kind":"missing"})).await?,
        "unknown_kind",
    );
    error_code(
        &invoke(
            &fixture.app,
            "setpoint_get",
            json!({"kind":Note::KIND,"uid":ResourceId::new_v4()}),
        )
        .await?,
        "not_found",
    );
    for spec in [json!({"text":"  "}), json!({"text":"x","unknown":true})] {
        error_code(
            &invoke(
                &fixture.app,
                "setpoint_create",
                json!({"kind":Note::KIND,"spec":spec}),
            )
            .await?,
            "invalid_spec",
        );
    }
    for arguments in [
        json!({"kind":Note::KIND,"spec":{"text":"x"},"status":{}}),
        json!({"kind":Note::KIND,"spec":{"text":"x"},"metadata":{"finalizers":["cleanup"]}}),
        json!({"kind":Note::KIND}),
    ] {
        let reply = invoke(&fixture.app, "setpoint_create", arguments).await?;
        assert_eq!(
            reply["result"]["isError"], true,
            "invalid input accepted: {reply}"
        );
    }
    for arguments in [
        json!({"kind":Note::KIND,"uid":"not-an-id","expected_revision":1,"spec":{"text":"x"}}),
        json!({"kind":Note::KIND,"uid":ResourceId::new_v4(),"expected_revision":0,"spec":{"text":"x"}}),
    ] {
        let reply = invoke(&fixture.app, "setpoint_update", arguments).await?;
        assert_eq!(
            reply["result"]["isError"], true,
            "invalid input accepted: {reply}"
        );
    }
    let unknown = invoke(&fixture.app, "unregistered_tool", json!({})).await?;
    assert_eq!(unknown["error"]["code"], -32602);
    assert_eq!(unknown["error"]["message"], "tool not found");
    assert!(unknown.get("result").is_none());
    assert_eq!(fixture.store.list().await?.len(), 0);
    Ok(())
}

#[tokio::test]
async fn history_matches_rest_filtering_and_retains_deleted_subjects() -> Result<()> {
    let fixture = setup(false).await?;
    let note = fixture
        .store
        .create(
            Note {
                text: "history".into(),
            },
            None,
        )
        .await?;
    let mut warning = Event::new(
        note.reference(),
        "controller",
        "Unavailable",
        "original evidence",
    );
    warning.level = EventLevel::Warning;
    warning.data = Some(json!({"provider":"original"}));
    fixture.store.emit(warning.clone()).await?;
    fixture
        .store
        .emit(Event::new(
            note.reference(),
            "controller",
            "Available",
            "recovered",
        ))
        .await?;
    fixture
        .store
        .mutate(note.metadata.uid, 1, Mutation::Delete)
        .await?;
    for (args, query) in [
        (json!({}), String::new()),
        (json!({"limit":1}), "?limit=1".into()),
        (json!({"level":"Warning"}), "?level=Warning".into()),
        (
            json!({"kind":Note::KIND,"uid":note.metadata.uid}),
            format!("?kind=mcp-note&uid={}", note.metadata.uid),
        ),
    ] {
        let mcp = output(&invoke(&fixture.app, "setpoint_history", args).await?)?;
        let rest = json_body(
            rest(
                &fixture.app,
                "GET",
                &format!("/api/v1/history{query}"),
                Value::Null,
            )
            .await?,
        )
        .await?;
        assert_eq!(mcp, rest);
    }
    let filtered =
        output(&invoke(&fixture.app, "setpoint_history", json!({"level":"Warning"})).await?)?;
    assert_eq!(filtered, json!({"events":[warning],"truncated":false}));
    for args in [
        json!({"limit":0}),
        json!({"limit":501}),
        json!({"uid":note.metadata.uid}),
        json!({"level":"unknown"}),
    ] {
        let reply = invoke(&fixture.app, "setpoint_history", args).await?;
        assert_eq!(
            reply["result"]["isError"], true,
            "invalid history accepted: {reply}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn mcp_keeps_shared_host_origin_and_frontend_routing_policy() -> Result<()> {
    for allow_any_host in [false, true] {
        let fixture = setup(allow_any_host).await?;
        for (host, origin, expected) in [
            (HOST, "http://127.0.0.1:3080", StatusCode::OK),
            (
                "folio.example:3080",
                "https://folio.example:3080",
                if allow_any_host {
                    StatusCode::OK
                } else {
                    StatusCode::FORBIDDEN
                },
            ),
            (HOST, "http://untrusted.example", StatusCode::FORBIDDEN),
        ] {
            let response = send(
                &fixture.app,
                "POST",
                "/mcp",
                &[
                    ("host", host),
                    ("origin", origin),
                    ("content-type", "application/json"),
                    ("accept", ACCEPT),
                ],
                Body::from(message("tools/list", json!({})).to_string()),
            )
            .await?;
            assert_eq!(response.status(), expected, "{host} {origin}");
            if expected == StatusCode::OK {
                assert_eq!(response.headers()["cache-control"], "no-store");
            }
        }
        for headers in [
            vec![("host", HOST), ("host", HOST)],
            vec![("host", HOST), ("sec-fetch-site", "cross-site")],
        ] {
            assert_eq!(
                send(&fixture.app, "POST", "/mcp", &headers, Body::empty())
                    .await?
                    .status(),
                StatusCode::FORBIDDEN
            );
        }
        assert_eq!(
            send(
                &fixture.app,
                "POST",
                "/mcp",
                &[
                    ("host", HOST),
                    ("origin", "http://127.0.0.1:3080"),
                    ("origin", "http://127.0.0.1:3080")
                ],
                Body::empty()
            )
            .await?
            .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            send(
                &fixture.app,
                "GET",
                "/mcp",
                &[("host", HOST)],
                Body::empty()
            )
            .await?
            .status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
        let frontend = send(
            &fixture.app,
            "GET",
            "/library",
            &[("host", HOST)],
            Body::empty(),
        )
        .await?;
        assert_eq!(frontend.status(), StatusCode::OK);
        assert_eq!(
            frontend.into_body().collect().await?.to_bytes(),
            "MCP frontend"
        );
    }
    Ok(())
}

#[tokio::test]
async fn transport_limits_and_shutdown_cancel_pending_admission() -> Result<()> {
    let fixture = setup(false).await?;
    for (method, accept, content_type, body, expected) in [
        (
            "POST",
            "application/json",
            "application/json",
            "{}".into(),
            StatusCode::NOT_ACCEPTABLE,
        ),
        (
            "POST",
            ACCEPT,
            "text/plain",
            "{}".into(),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
        (
            "PUT",
            ACCEPT,
            "application/json",
            "{}".into(),
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            "POST",
            ACCEPT,
            "application/json",
            "{".into(),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
        (
            "POST",
            ACCEPT,
            "application/json",
            "x".repeat(1024 * 1024 + 1),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
    ] {
        let response = send(
            &fixture.app,
            method,
            "/mcp",
            &[
                ("host", HOST),
                ("accept", accept),
                ("content-type", content_type),
            ],
            Body::from(body),
        )
        .await?;
        assert_eq!(response.status(), expected);
    }
    let request = send(&fixture.app,"POST","/mcp",&[("host",HOST),("accept",ACCEPT),("content-type","application/json")],Body::from(message("tools/call",json!({"name":"setpoint_create","arguments":{"kind":Note::KIND,"spec":{"text":"hold"}}})).to_string()));
    tokio::pin!(request);
    tokio::select! {
        () = fixture.gate.entered.notified() => {},
        response = &mut request => anyhow::bail!("admission finished before shutdown: {:?}",response?.status()),
        () = tokio::time::sleep(Duration::from_secs(2)) => anyhow::bail!("admission did not start"),
    }
    fixture.shutdown.cancel();
    let response = tokio::time::timeout(Duration::from_secs(2), request).await??;
    assert!(response.status().is_server_error());
    tokio::time::timeout(Duration::from_secs(2), fixture.gate.dropped.notified())
        .await
        .context("shutdown left the admission future running")?;
    fixture.gate.release.notify_one();
    assert_eq!(fixture.store.list().await?.len(), 0);
    assert_shutdown_rejects_new_create(&fixture).await?;
    Ok(())
}

async fn assert_shutdown_rejects_new_create(fixture: &Fixture) -> Result<()> {
    let response = send(
        &fixture.app,
        "POST",
        "/mcp",
        &[
            ("host", HOST),
            ("accept", ACCEPT),
            ("content-type", "application/json"),
        ],
        Body::from(
            message(
                "tools/call",
                json!({
                    "name":"setpoint_create", "arguments":{"kind":Note::KIND,"spec":{"text":"hold"}}
                }),
            )
            .to_string(),
        ),
    )
    .await?;
    if response.status() == StatusCode::OK {
        let reply = json_body(response).await?;
        assert_eq!(
            reply["result"]["isError"], true,
            "shutdown reported success: {reply}"
        );
    } else {
        assert!(response.status().is_server_error());
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(50), fixture.gate.entered.notified())
            .await
            .is_err(),
        "a request received after shutdown started admission"
    );
    assert_eq!(fixture.store.list().await?.len(), 0);
    Ok(())
}

async fn tcp_rpc(address: std::net::SocketAddr, input: Value) -> Result<Value> {
    let mut socket = TcpStream::connect(address).await?;
    let body = input.to_string();
    let request = format!(
        "POST /mcp HTTP/1.1\r\nHost: {HOST}\r\nAccept: {ACCEPT}\r\nContent-Type: application/json\r\nMCP-Protocol-Version: 2025-11-25\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(request.as_bytes()).await?;
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(2), socket.read_to_string(&mut response)).await??;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .context("HTTP response delimiter")?;
    ensure!(
        headers.starts_with("HTTP/1.1 200"),
        "HTTP failure: {response}"
    );
    ensure!(
        !headers.to_ascii_lowercase().contains("mcp-session-id:"),
        "unexpected session: {headers}"
    );
    Ok(serde_json::from_str(body)?)
}

#[tokio::test]
async fn live_http_initialization_and_tool_call_need_no_session() -> Result<()> {
    let fixture = setup(true).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let stop = fixture.shutdown.clone();
    let guard = stop.clone().drop_guard();
    let running = tokio::spawn(setpoint_server::serve(
        listener,
        fixture.app,
        stop.clone(),
        |_| async { Ok::<(), Infallible>(()) },
    ));
    let initialized = tcp_rpc(address,message("initialize",json!({"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"tcp-integration","version":"1"}}))).await?;
    assert_eq!(initialized["result"]["protocolVersion"], "2025-11-25");
    let created = output(&tcp_rpc(address,message("tools/call",json!({"name":"setpoint_create","arguments":{"kind":Note::KIND,"spec":{"text":"  live  "}}}))).await?)?;
    assert_eq!(created["spec"]["text"], "live");
    assert_eq!(fixture.store.list().await?.len(), 1);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(2), running).await???;
    guard.disarm();
    Ok(())
}

#[tokio::test]
async fn host_operations_share_rest_mcp_contract_and_registered_reads() -> Result<()> {
    use rmcp::model::{GetPromptResult, Prompt, PromptMessage, Role};
    use setpoint_server::Operation;

    #[derive(Deserialize, JsonSchema)]
    struct Lookup {
        name: String,
    }

    #[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
    struct Unexposed {}
    impl ResourceSpec for Unexposed {
        const KIND: &'static str = "fixture/Unexposed.v1";
        type Status = ();
    }

    let store = Arc::new(MemoryStore::new()?);
    let note = store
        .create(
            Note {
                text: "from memory".into(),
            },
            None,
        )
        .await?;
    let mut registry = Registry::default();
    registry.register(store, "Test note", Ok)?;
    registry.expose_mcp_resources(Note::KIND)?;
    let unexposed = Arc::new(MemoryStore::new()?);
    let unexposed_resource = unexposed.create(Unexposed {}, None).await?;
    registry.register(unexposed, "Kind visible through generic reads only", Ok)?;
    registry.register_operation(
        Operation {
            method: axum::http::Method::GET,
            path: "/catalog",
            tool: "catalog_lookup",
            description: "Look up a fixture catalog entry",
        },
        |input: Lookup| async move {
            if input.name == "private" {
                return Err(Error::Forbidden("private catalog entry".into()));
            }
            Ok(json!(["echo", input.name]))
        },
    )?;
    registry.register_mcp_prompt(
        Prompt::new("catalog_help", Some("Describe a catalog"), None),
        |_| async {
            Ok(GetPromptResult::new(vec![PromptMessage::new_text(
                Role::User,
                "Describe the catalog",
            )]))
        },
    )?;
    let app = router(
        registry,
        HOST.parse()?,
        Options::default(),
        CancellationToken::new(),
    )
    .await?;

    assert_catalog_operation(&app).await?;

    let templates = rpc(&app, "resources/templates/list", json!({})).await?;
    let template = templates["result"]["resourceTemplates"][0]["uriTemplate"]
        .as_str()
        .context("native resource template")?;
    let uri = template.replace("{uid}", &note.metadata.uid.to_string());
    let read = rpc(&app, "resources/read", json!({"uri":uri})).await?;
    let content = &read["result"]["contents"][0];
    assert_eq!(content["mimeType"], "application/json");
    let mcp_resource: Value =
        serde_json::from_str(content["text"].as_str().context("resource text")?)?;
    let url = format!(
        "/api/v1/resources/{}?kind={}",
        note.metadata.uid,
        Note::KIND
    );
    let response = send(&app, "GET", &url, &[("host", HOST)], Body::empty()).await?;
    assert_eq!(mcp_resource, json_body(response).await?);
    let other = format!(
        "setpoint://resources/{}?kind=fixture%2FUnexposed.v1",
        unexposed_resource.metadata.uid,
    );
    let hidden = rpc(&app, "resources/read", json!({"uri":other})).await?;
    assert_eq!(hidden["error"]["code"], -32002);
    let generic = invoke(
        &app,
        "setpoint_get",
        json!({
            "kind":Unexposed::KIND, "uid":unexposed_resource.metadata.uid,
        }),
    )
    .await?;
    assert_eq!(
        output(&generic)?["metadata"]["uid"],
        unexposed_resource.metadata.uid.to_string()
    );

    assert_catalog_prompt(&app).await?;
    Ok(())
}

async fn assert_catalog_operation(app: &Router) -> Result<()> {
    let tools = rpc(app, "tools/list", json!({})).await?;
    assert!(
        tools["result"]["tools"]
            .as_array()
            .context("discovered tools")?
            .iter()
            .any(|tool| tool["name"] == "catalog_lookup"
                && tool["inputSchema"]["properties"]["name"]["type"] == "string")
    );
    let get = |path| send(app, "GET", path, &[("host", HOST)], Body::empty());
    let rest_value = json_body(get("/api/v1/catalog?name=demo").await?).await?;
    let mcp_value = output(&invoke(app, "catalog_lookup", json!({"name":"demo"})).await?)?;
    assert_eq!(rest_value, json!(["echo", "demo"]));
    assert_eq!(rest_value, mcp_value["result"]);
    let denied = get("/api/v1/catalog?name=private").await?;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    assert_eq!(json_body(denied).await?["error"]["code"], "forbidden");
    error_code(
        &invoke(app, "catalog_lookup", json!({"name":"private"})).await?,
        "forbidden",
    );
    let invalid = get("/api/v1/catalog?name=demo&extra=unexpected").await?;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    error_code(
        &invoke(
            app,
            "catalog_lookup",
            json!({"name":"demo","extra":"unexpected"}),
        )
        .await?,
        "invalid_request",
    );
    Ok(())
}

async fn assert_catalog_prompt(app: &Router) -> Result<()> {
    let prompts = rpc(app, "prompts/list", json!({})).await?;
    assert_eq!(prompts["result"]["prompts"][0]["name"], "catalog_help");
    let prompt = rpc(app, "prompts/get", json!({"name":"catalog_help"})).await?;
    assert_eq!(
        prompt["result"]["messages"][0]["content"]["text"],
        "Describe the catalog"
    );
    Ok(())
}
