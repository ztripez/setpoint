//! Tests use a test-only resource kind to verify generic registry dispatch.
use anyhow::{Context, Result, ensure};
use axum::Router;
use axum::{
    body::Body,
    http::{Request, StatusCode},
    response::Response,
};
use futures::StreamExt;
use http_body_util::BodyExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setpoint::{CancellationToken, SqliteStore};
use setpoint::{Mutation, Resource, ResourceSpec, Store};
use setpoint_server::{Error, Options, Registry, router};
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct Note {
    title: String,
}
impl ResourceSpec for Note {
    const KIND: &'static str = "test/Note.v1";
    type Status = ();
}
const SELECT: &str = "/api/v1/resources?kind=test%2FNote.v1";
const HOST: &str = "127.0.0.1:3077";
async fn registry(directory: &std::path::Path) -> Result<Registry> {
    let mut registry = Registry::default();
    let store = Arc::new(SqliteStore::<Note>::open(directory.join("state.sqlite")).await?);
    registry.register::<Note>(store, "Transport test note", |note: Note| {
        if note.title.trim().is_empty() {
            return Err(Error::Invalid("title must not be blank".into()));
        }
        Ok(note)
    })?;
    Ok(registry)
}
async fn routes(registry: Registry, stop: CancellationToken) -> Result<Router> {
    Ok(router(registry, HOST.parse()?, Options::default(), stop).await?)
}
async fn request(app: &Router, method: &str, path: &str, input: Option<Value>) -> Result<Response> {
    Ok(app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("Host", HOST)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    input.map_or_else(String::new, |input| input.to_string()),
                ))?,
        )
        .await?)
}
async fn json_body(response: Response) -> Result<Value> {
    Ok(serde_json::from_slice(
        &response.into_body().collect().await?.to_bytes(),
    )?)
}

#[tokio::test]
async fn discovery_crud_and_revision_conflicts_use_the_registered_store() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let registry = registry(dir.path()).await?;
    let app = routes(registry.clone(), CancellationToken::new()).await?;
    let kinds = json_body(request(&app, "GET", "/api/v1/kinds", None).await?).await?;
    assert_eq!(kinds[0]["kind"], Note::KIND);
    let schema =
        json_body(request(&app, "GET", "/api/v1/schema?kind=test%2FNote.v1", None).await?).await?;
    assert_eq!(schema["properties"]["title"]["type"], "string");
    let response = request(
        &app,
        "POST",
        SELECT,
        Some(json!({"spec":{"title":"first"},"name":"label"})),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let created: Resource<Note> = serde_json::from_value(json_body(response).await?)?;
    assert_eq!(created.metadata.name.as_deref(), Some("label"));
    let path = format!(
        "/api/v1/resources/{}?kind=test%2FNote.v1",
        created.metadata.uid
    );
    let response = request(
        &app,
        "PUT",
        &path,
        Some(json!({"spec":{"title":"second"},"expected_revision":1})),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let updated: Resource<Note> = serde_json::from_value(json_body(response).await?)?;
    assert_eq!(updated.metadata.generation, 2);
    let conflict = request(
        &app,
        "PUT",
        &path,
        Some(json!({"spec":{"title":"lost update"},"expected_revision":1})),
    )
    .await?;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(
        json_body(conflict).await?["error"]["code"],
        "revision_conflict"
    );
    assert_eq!(
        registry
            .store::<Note, SqliteStore<Note>>()?
            .get(created.metadata.uid)
            .await?
            .context("note")?
            .spec
            .title,
        "second"
    );
    assert_eq!(
        request(&app, "DELETE", &format!("{path}&expected_revision=1"), None)
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        request(&app, "DELETE", &format!("{path}&expected_revision=2"), None)
            .await?
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        request(&app, "GET", &path, None).await?.status(),
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test]
async fn deletion_preserves_cleanup_and_input_cannot_write_status_or_finalizers() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let registry = registry(dir.path()).await?;
    let store = registry.store::<Note, SqliteStore<Note>>()?;
    let note = store
        .create(
            Note {
                title: "retained".into(),
            },
            None,
        )
        .await?;
    let note = store
        .mutate(
            note.metadata.uid,
            note.metadata.revision,
            Mutation::AddFinalizer("cleanup".into()),
        )
        .await?
        .context("note")?;
    let app = routes(registry.clone(), CancellationToken::new()).await?;
    let path = format!(
        "/api/v1/resources/{}?kind=test%2FNote.v1&expected_revision={}",
        note.metadata.uid, note.metadata.revision
    );
    let response = request(&app, "DELETE", &path, None).await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let deleting: Resource<Note> = serde_json::from_value(json_body(response).await?)?;
    assert!(deleting.metadata.deletion_timestamp.is_some());
    assert!(deleting.metadata.finalizers.contains("cleanup"));
    for input in [
        json!({"spec":{"title":"invalid"},"status":{}}),
        json!({"spec":{"title":"invalid"},"metadata":{"finalizers":[]}}),
    ] {
        assert_eq!(
            request(&app, "POST", SELECT, Some(input)).await?.status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
    assert_eq!(store.list().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn invalid_input_unknown_routes_and_browser_origins_are_visible_errors() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let app = routes(registry(dir.path()).await?, CancellationToken::new()).await?;
    for spec in [json!({"title":""}), json!({"title":"a","unknown":true})] {
        let response = request(&app, "POST", SELECT, Some(json!({"spec":spec}))).await?;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(json_body(response).await?["error"]["code"], "invalid_spec");
    }
    for path in [
        "/api/v1/resources?kind=unknown",
        "/api/v2/kinds",
        "/api/v1/missing",
    ] {
        assert_eq!(
            request(&app, "GET", path, None).await?.status(),
            StatusCode::NOT_FOUND
        );
    }
    assert_eq!(
        request(&app, "GET", "/api/v1/resources", None)
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );
    for (host, origin) in [
        ("attacker.example:3077", "http://attacker.example:3077"),
        (HOST, "http://attacker.example"),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/kinds")
                    .header("Host", host)
                    .header("Origin", origin)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(SELECT)
                .header("Host", HOST)
                .header("Content-Type", "application/json")
                .body(Body::from("x".repeat(1024 * 1024 + 1)))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    Ok(())
}

#[tokio::test]
async fn sse_detects_external_writes_after_initial_resync_and_closes_on_shutdown() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let stop = CancellationToken::new();
    let app = routes(registry(dir.path()).await?, stop.clone()).await?;
    let response = request(&app, "GET", "/api/v1/events", None).await?;
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut stream = response.into_body().into_data_stream();
    for _ in 0..2 {
        let frame = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await?
            .context("resync frame")??;
        ensure!(
            String::from_utf8(frame.to_vec())?.contains("event: resync"),
            "expected resync"
        );
    }
    let external = registry(dir.path()).await?;
    external
        .store::<Note, SqliteStore<Note>>()?
        .create(
            Note {
                title: "external".into(),
            },
            None,
        )
        .await?;
    let frame = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await?
        .context("external write notification")??;
    let frame = String::from_utf8(frame.to_vec())?;
    assert!(frame.contains("event: resync"));
    assert!(frame.contains(Note::KIND));
    let list = json_body(request(&app, "GET", SELECT, None).await?).await?;
    assert_eq!(list.as_array().context("list")?.len(), 1);
    stop.cancel();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn static_frontend_does_not_mask_api_errors_and_listener_stays_local() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let assets = tempfile::tempdir()?;
    tokio::fs::write(assets.path().join("index.html"), "<main>ARR UI</main>").await?;
    let app = router(
        registry(dir.path()).await?,
        HOST.parse()?,
        Options {
            ui_directory: Some(assets.path().to_path_buf()),
            development_origin: Some("http://127.0.0.1:5173".into()),
            ..Options::default()
        },
        CancellationToken::new(),
    )
    .await?;
    let response = request(&app, "GET", "/library", None).await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.into_body().collect().await?.to_bytes(),
        "<main>ARR UI</main>"
    );
    assert_eq!(
        request(&app, "GET", "/api/missing", None).await?.status(),
        StatusCode::NOT_FOUND
    );
    assert!(
        router(
            registry(dir.path()).await?,
            "0.0.0.0:3077".parse()?,
            Options::default(),
            CancellationToken::new()
        )
        .await
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn durable_history_is_filtered_bounded_and_survives_deleted_subjects() -> Result<()> {
    use setpoint::{Event, EventLevel};
    let dir = tempfile::tempdir()?;
    let initial = registry(dir.path()).await?;
    let store = initial.store::<Note, SqliteStore<Note>>()?;
    let first = store
        .create(
            Note {
                title: "first".into(),
            },
            None,
        )
        .await?;
    let second = store
        .create(
            Note {
                title: "second".into(),
            },
            None,
        )
        .await?;
    let mut warning = Event::new(
        first.reference(),
        "unfamiliar-controller",
        "Unavailable",
        "Something failed",
    );
    warning.level = EventLevel::Warning;
    warning.data = Some(json!({"evidence": {"provider": "original"}}));
    store.emit(warning.clone()).await?;
    let recovery = Event::new(
        second.reference(),
        "unfamiliar-controller",
        "Available",
        "Recovered",
    );
    store.emit(recovery.clone()).await?;
    store
        .mutate(first.metadata.uid, 1, Mutation::Delete)
        .await?;
    drop(store);
    drop(initial);
    let app = routes(registry(dir.path()).await?, CancellationToken::new()).await?;
    let all = json_body(request(&app, "GET", "/api/v1/history", None).await?).await?;
    assert_eq!(
        all,
        json!({"events": [recovery, warning], "truncated": false})
    );
    let limited = json_body(request(&app, "GET", "/api/v1/history?limit=1", None).await?).await?;
    assert_eq!(limited, json!({"events": [recovery], "truncated": true}));
    for query in [
        format!("kind=test%2FNote.v1&uid={}", first.metadata.uid),
        "level=Warning".into(),
    ] {
        let result =
            json_body(request(&app, "GET", &format!("/api/v1/history?{query}"), None).await?)
                .await?;
        assert_eq!(result, json!({"events": [warning], "truncated": false}));
    }
    for query in [
        "limit=0",
        "limit=501",
        "level=invalid",
        "extra=value",
        "uid=not-a-uuid",
        &format!("uid={}", first.metadata.uid),
    ] {
        assert_eq!(
            request(&app, "GET", &format!("/api/v1/history?{query}"), None)
                .await?
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        request(&app, "GET", "/api/v1/history?kind=unregistered", None)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        request(&app, "POST", "/api/v1/history", Some(json!({})))
            .await?
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );
    Ok(())
}
