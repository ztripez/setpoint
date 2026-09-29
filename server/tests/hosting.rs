//! Shared admission, browser policy, and runtime lifecycle boundaries.
use anyhow::{Context, Result};
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
    routing::get,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use setpoint::{CancellationToken, MemoryStore, ResourceSpec, Store, async_trait};
use setpoint_server::{Admission, Error, Options, Registry, ServeError, router, serve};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tower::ServiceExt;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct Note {
    text: String,
}
impl ResourceSpec for Note {
    const KIND: &'static str = "note";
    type Status = ();
}
struct Normalize;
#[async_trait]
impl Admission<Note> for Normalize {
    async fn prepare(&self, mut spec: Note) -> Result<Note, Error> {
        tokio::task::yield_now().await;
        spec.text = spec.text.trim().to_owned();
        if spec.text.is_empty() {
            return Err(Error::Invalid("empty note".into()));
        }
        Ok(spec)
    }
}
#[tokio::test]
async fn asynchronous_admission_and_typed_access_share_one_authoritative_store() -> Result<()> {
    let store = Arc::new(MemoryStore::<Note>::new()?);
    let mut registry = Registry::default();
    registry.register(store.clone(), "note", Normalize)?;
    assert!(Arc::ptr_eq(
        &store,
        &registry.store::<Note, MemoryStore<Note>>()?
    ));
    let endpoint = registry.resource(Note::KIND)?;
    endpoint
        .create(serde_json::json!({"text":"  hello  "}), None)
        .await?;
    assert_eq!(store.list().await?[0].spec.text, "hello");
    assert!(
        endpoint
            .create(serde_json::json!({"text":" "}), None)
            .await
            .is_err()
    );
    assert!(
        endpoint
            .create(
                serde_json::json!({"text":"x","nested":{"ignored":true}}),
                None
            )
            .await
            .is_err()
    );
    assert_eq!(store.list().await?.len(), 1);
    Ok(())
}
#[tokio::test]
async fn extension_routes_share_host_policy_and_explicit_development_origins() -> Result<()> {
    let address = "127.0.0.1:3080".parse()?;
    for origin in [
        "https://localhost:5173",
        "http://example.org",
        "http://localhost:5173/",
        "http://user@localhost:5173",
        "http://localhost:5173/path",
    ] {
        let options = Options {
            development_origin: Some(origin.into()),
            ..Options::default()
        };
        assert!(
            router(
                Registry::default(),
                address,
                options,
                CancellationToken::new()
            )
            .await
            .is_err()
        );
    }
    let app = router(
        Registry::default(),
        address,
        Options {
            development_origin: Some("http://127.0.0.1:5173".into()),
            api_routes: Router::new().route("/extension", get(|| async { "application metadata" })),
            ..Options::default()
        },
        CancellationToken::new(),
    )
    .await?;
    for (host, origin, status) in [
        ("127.0.0.1:3080", "http://127.0.0.1:5173", StatusCode::OK),
        (
            "127.0.0.1:3080",
            "http://attacker.example",
            StatusCode::FORBIDDEN,
        ),
        (
            "attacker.example",
            "http://127.0.0.1:5173",
            StatusCode::FORBIDDEN,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/extension")
                    .header("host", host)
                    .header("origin", origin)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), status);
    }
    let duplicate = Request::builder()
        .uri("/api/v1/kinds")
        .header("host", "127.0.0.1:3080")
        .header("host", "attacker.example")
        .body(Body::empty())?;
    assert_eq!(
        app.oneshot(duplicate).await?.status(),
        StatusCode::FORBIDDEN
    );
    Ok(())
}
#[tokio::test]
async fn catalog_only_runtime_keeps_http_alive_and_cancellation_drains() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let stop = CancellationToken::new();
    let app = router(
        Registry::default(),
        address,
        Options::default(),
        stop.clone(),
    )
    .await?;
    let running = tokio::spawn(serve(listener, app, stop.clone(), |_| async {
        Ok::<_, Error>(())
    }));
    let mut client = TcpStream::connect(address).await?;
    client
        .write_all(
            format!("GET /healthz HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(2), client.read_to_string(&mut response)).await??;
    assert!(response.starts_with("HTTP/1.1 200"));
    assert!(!running.is_finished());
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(2), running).await???;
    Ok(())
}
#[tokio::test]
async fn application_failure_is_returned_and_cancels_http() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let stop = CancellationToken::new();
    let app = router(
        Registry::default(),
        listener.local_addr()?,
        Options::default(),
        stop.clone(),
    )
    .await?;
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        serve(listener, app, stop.clone(), |_| async {
            Err(Error::Invalid("runtime failed".into()))
        }),
    )
    .await?;
    assert!(
        matches!(result,Err(ServeError::Application(Error::Invalid(ref message))) if message == "runtime failed")
    );
    assert!(stop.is_cancelled());
    Ok(())
}
#[tokio::test(start_paused = true)]
async fn cancellation_has_a_bounded_drain_deadline() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let stop = CancellationToken::new();
    let app = router(
        Registry::default(),
        listener.local_addr()?,
        Options::default(),
        stop.clone(),
    )
    .await?;
    let (started, receiver) = tokio::sync::oneshot::channel();
    let running = tokio::spawn(serve(listener, app, stop.clone(), |_| async {
        started
            .send(())
            .map_err(|()| Error::Invalid("receiver dropped".into()))?;
        std::future::pending::<Result<(), Error>>().await
    }));
    receiver.await.context("runtime started")?;
    stop.cancel();
    assert!(matches!(running.await?, Err(ServeError::Shutdown(_))));
    Ok(())
}
