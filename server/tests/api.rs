//! HTTP contracts over a real canonical typed store, without a controller race.
use anyhow::{Context, Result};
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use futures::StreamExt;
use http_body_util::BodyExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setpoint::{CancellationToken, MemoryStore, Mutation, ResourceId, ResourceSpec, Store};
use setpoint_server::{Error, Options, Registry, router};
use std::{sync::Arc, time::Duration};
use tower::ServiceExt;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Spec {
    value: u32,
}
impl ResourceSpec for Spec {
    const KIND: &'static str = "test";
    type Status = ();
}
async fn setup() -> Result<(Router, Arc<MemoryStore<Spec>>, CancellationToken)> {
    let store = Arc::new(MemoryStore::with_watch_capacity(2)?);
    let mut registry = Registry::default();
    registry.register(store.clone(), "Test value", |s: Spec| {
        if s.value > 100 {
            Err(Error::Invalid("value exceeds 100".into()))
        } else {
            Ok(s)
        }
    })?;
    assert!(registry.register(store.clone(), "Duplicate", Ok).is_err());
    let stop = CancellationToken::new();
    Ok((
        router(
            registry,
            "127.0.0.1:3080".parse()?,
            Options::default(),
            stop.clone(),
        )
        .await?,
        store,
        stop,
    ))
}
async fn call(app: &Router, method: &str, uri: &str, body: Value) -> Result<(StatusCode, Value)> {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("host", "127.0.0.1:3080")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))?,
        )
        .await?;
    let status = response.status();
    let bytes = response.into_body().collect().await?.to_bytes();
    Ok((
        status,
        if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)?
        },
    ))
}
#[tokio::test]
async fn desired_writes_preserve_store_ownership_and_revision_contract() -> Result<()> {
    let (app, store, _) = setup().await?;
    assert_eq!(
        call(&app, "GET", "/api/v1/kinds", Value::Null).await?.1,
        json!([{"kind":"test","description":"Test value"}])
    );
    let schema = call(&app, "GET", "/api/v1/schema?kind=test", Value::Null)
        .await?
        .1;
    assert!(schema["properties"]["value"].is_object());
    let (status, created) = call(
        &app,
        "POST",
        "/api/v1/resources?kind=test",
        json!({"spec":{"value":1},"name":"one"}),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let uid: ResourceId = serde_json::from_value(created["metadata"]["uid"].clone())?;
    assert_eq!(
        created,
        serde_json::to_value(store.get(uid).await?.context("created")?)?
    );
    let uri = format!("/api/v1/resources/{uid}?kind=test");
    let unchanged = call(
        &app,
        "PUT",
        &uri,
        json!({"spec":{"value":1},"expected_revision":1}),
    )
    .await?
    .1;
    assert_eq!(unchanged, created);
    let updated = call(
        &app,
        "PUT",
        &uri,
        json!({"spec":{"value":2},"expected_revision":1}),
    )
    .await?
    .1;
    assert_eq!(updated["metadata"]["generation"], 2);
    assert_eq!(updated["status"]["observed_generation"], 0);
    assert_eq!(
        call(
            &app,
            "PUT",
            &uri,
            json!({"spec":{"value":3},"expected_revision":1})
        )
        .await?
        .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        call(
            &app,
            "DELETE",
            &format!("{uri}&expected_revision=1"),
            Value::Null
        )
        .await?
        .0,
        StatusCode::CONFLICT
    );
    for body in [
        json!({"spec":{"value":3}}),
        json!({"spec":{"value":3},"expected_revision":0}),
        json!({"spec":{"value":3},"expected_revision":2,"status":{}}),
    ] {
        assert!(call(&app, "PUT", &uri, body).await?.0.is_client_error());
    }
    for body in [
        json!({"spec":{"value":101}}),
        json!({"spec":{"value":1,"unknown":true}}),
        json!({"spec":{"value":1},"metadata":{"finalizers":["x"]}}),
    ] {
        assert!(
            call(&app, "POST", "/api/v1/resources?kind=test", body)
                .await?
                .0
                .is_client_error()
        );
    }
    assert_eq!(store.list().await?.len(), 1);
    Ok(())
}
#[tokio::test]
async fn deletion_waits_for_controller_owned_finalizers() -> Result<()> {
    let (app, store, _) = setup().await?;
    let created = store.create(Spec { value: 2 }, None).await?;
    let uid = created.metadata.uid;
    let uri = format!("/api/v1/resources/{uid}?kind=test");
    let resource = store
        .mutate(uid, 1, Mutation::AddFinalizer("cleanup".into()))
        .await?
        .context("protected")?;
    let (status, deleting) = call(
        &app,
        "DELETE",
        &format!("{uri}&expected_revision={}", resource.metadata.revision),
        Value::Null,
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED);
    let revision = deleting["metadata"]["revision"]
        .as_u64()
        .context("revision")?;
    assert_eq!(
        call(
            &app,
            "PUT",
            &uri,
            json!({"spec":{"value":4},"expected_revision":revision})
        )
        .await?
        .0,
        StatusCode::CONFLICT
    );
    store
        .mutate(uid, revision, Mutation::RemoveFinalizer("cleanup".into()))
        .await?;
    assert_eq!(
        call(&app, "GET", &uri, Value::Null).await?.0,
        StatusCode::NOT_FOUND
    );
    let other = store.create(Spec { value: 2 }, None).await?;
    assert_eq!(
        call(
            &app,
            "DELETE",
            &format!(
                "/api/v1/resources/{}?kind=test&expected_revision=1",
                other.metadata.uid
            ),
            Value::Null
        )
        .await?
        .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(&app, "GET", "/api/v1/resources?kind=missing", Value::Null)
            .await?
            .0,
        StatusCode::NOT_FOUND
    );
    Ok(())
}
#[tokio::test]
async fn browser_protection_and_body_limits_apply_before_mutation() -> Result<()> {
    let (app, store, _) = setup().await?;
    for (host, origin) in [
        ("attacker.example:3080", None),
        ("127.0.0.1:3080", Some("https://attacker.example")),
        ("127.0.0.1:3080", Some("null")),
    ] {
        let mut request = Request::builder().uri("/healthz").header("host", host);
        if let Some(origin) = origin {
            request = request.header("origin", origin);
        }
        assert_eq!(
            app.clone()
                .oneshot(request.body(Body::empty())?)
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .header("host", "localhost:3080")
                .header("origin", "http://localhost:3080")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let oversized = json!({"spec":{"value":1},"name":"a".repeat(1024*1024)});
    assert_eq!(
        call(&app, "POST", "/api/v1/resources?kind=test", oversized)
            .await?
            .0,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert_eq!(store.list().await?.len(), 0);
    assert!(
        router(
            Registry::default(),
            "0.0.0.0:3080".parse()?,
            Options::default(),
            CancellationToken::new()
        )
        .await
        .is_err()
    );
    Ok(())
}
#[tokio::test]
async fn sse_installs_watch_before_resync_reports_lag_and_closes_on_shutdown() -> Result<()> {
    let (app, store, stop) = setup().await?;
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/events?kind=test")
                .header("host", "127.0.0.1:3080")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut stream = response.into_body().into_data_stream();
    let first = stream.next().await.context("initial resync")??;
    assert!(std::str::from_utf8(&first)?.contains("event: resync"));
    // Drain the store's own initial resync before deliberately overflowing its watch.
    let second = stream.next().await.context("store resync")??;
    assert!(std::str::from_utf8(&second)?.contains("event: resync"));
    for value in 0..5 {
        store.create(Spec { value }, None).await?;
    }
    let lag = stream.next().await.context("lag hint")??;
    assert!(std::str::from_utf8(&lag)?.contains("event: resync"));
    let next = stream.next().await.context("invalidation")??;
    let next = std::str::from_utf8(&next)?;
    assert!(next.contains("event: invalidate") && next.contains("\"kind\":\"test\""));
    assert!(!next.contains("id:"));
    assert_eq!(store.list().await?.len(), 5);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(1), async {
        while stream.next().await.is_some() {}
    })
    .await?;
    Ok(())
}
