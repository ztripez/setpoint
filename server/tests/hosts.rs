//! Host opt-in preserves browser-origin checks across API and frontend routes.

use anyhow::Result;
use axum::{
    Router,
    body::Body,
    http::{HeaderValue, Method, Request, StatusCode},
    response::Response,
    routing::get,
};
use http_body_util::BodyExt;
use setpoint::CancellationToken;
use setpoint_server::{NoArguments, Operation, Options, Registry, router};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tempfile::TempDir;
use tower::ServiceExt;

struct Fixture {
    app: Router,
    mutations: Arc<AtomicUsize>,
    _ui: TempDir,
}

async fn setup(address: &str, allow_any_host: bool) -> Result<Fixture> {
    let ui = tempfile::tempdir()?;
    tokio::fs::write(ui.path().join("index.html"), "frontend index").await?;
    tokio::fs::write(ui.path().join("asset.txt"), "frontend asset").await?;
    let mutations = Arc::new(AtomicUsize::new(0));
    let writes = Arc::clone(&mutations);
    let app = router(
        Registry::default(),
        address.parse()?,
        Options {
            allow_any_host,
            ui_directory: Some(ui.path().to_owned()),
            development_origin: Some("http://localhost:5173".into()),
            api_routes: Router::new().route(
                "/extension",
                get(|| async { "application metadata" }).post(move || {
                    let writes = Arc::clone(&writes);
                    async move {
                        writes.fetch_add(1, Ordering::SeqCst);
                        StatusCode::NO_CONTENT
                    }
                }),
            ),
        },
        CancellationToken::new(),
    )
    .await?;
    Ok(Fixture {
        app,
        mutations,
        _ui: ui,
    })
}

async fn call(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Result<Response> {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    Ok(app.clone().oneshot(request.body(Body::empty())?).await?)
}

#[tokio::test]
async fn registered_operations_are_available_on_rest() -> Result<()> {
    let mut registry = Registry::default();
    registry.register_operation(
        Operation {
            method: Method::GET,
            path: "/catalog",
            tool: "catalog",
            description: "List entries in the catalog.",
        },
        |_: NoArguments| async { Ok(["sample"]) },
    )?;
    let app = router(
        registry,
        "127.0.0.1:3080".parse()?,
        Options::default(),
        CancellationToken::new(),
    )
    .await?;
    let host = [("host", "127.0.0.1:3080")];
    let response = call(&app, "GET", "/api/v1/catalog", &host).await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.into_body().collect().await?.to_bytes(),
        r#"["sample"]"#
    );
    #[cfg(not(feature = "mcp"))]
    assert_eq!(
        call(&app, "POST", "/mcp", &host).await?.status(),
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test]
async fn default_policy_still_requires_loopback_listeners_and_known_hosts() -> Result<()> {
    assert!(!Options::default().allow_any_host);
    for address in ["0.0.0.0:3080", "[::]:3080", "192.0.2.1:3080"] {
        assert!(
            router(
                Registry::default(),
                address.parse()?,
                Options::default(),
                CancellationToken::new(),
            )
            .await
            .is_err(),
            "default policy accepted listener {address}"
        );
    }
    let fixture = setup("127.0.0.1:3080", false).await?;
    for path in ["/healthz", "/asset.txt", "/library", "/api/v1/kinds"] {
        for host in ["127.0.0.1:3080", "localhost:3080"] {
            assert_eq!(
                call(&fixture.app, "GET", path, &[("host", host)])
                    .await?
                    .status(),
                StatusCode::OK,
                "{host} {path}"
            );
        }
        assert_eq!(
            call(&fixture.app, "GET", path, &[("host", "folio.home:3080")])
                .await?
                .status(),
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn opt_in_serves_arbitrary_hosts_and_allows_same_origin_mutations() -> Result<()> {
    let fixture = setup("0.0.0.0:3080", true).await?;
    assert!(setup("[::]:3080", true).await.is_ok());
    for host in [
        "folio.home:3080",
        "docs.example",
        "192.0.2.45:3080",
        "[2001:db8::45]:3080",
    ] {
        for (path, expected) in [
            ("/healthz", "{\"status\":\"ok\"}"),
            ("/asset.txt", "frontend asset"),
            ("/library", "frontend index"),
            ("/api/v1/kinds", "[]"),
            ("/api/v1/extension", "application metadata"),
        ] {
            let response = call(&fixture.app, "GET", path, &[("host", host)]).await?;
            assert_eq!(response.status(), StatusCode::OK, "{host} {path}");
            let bytes = response.into_body().collect().await?.to_bytes();
            assert_eq!(std::str::from_utf8(&bytes)?, expected);
        }
        for scheme in ["http", "https"] {
            let origin = format!("{scheme}://{host}");
            assert_eq!(
                call(
                    &fixture.app,
                    "POST",
                    "/api/v1/extension",
                    &[("host", host), ("origin", &origin)],
                )
                .await?
                .status(),
                StatusCode::NO_CONTENT,
                "{origin}"
            );
        }
    }
    for origin in ["http://localhost:3080", "http://localhost:5173"] {
        assert_eq!(
            call(
                &fixture.app,
                "POST",
                "/api/v1/extension",
                &[("host", "folio.home:3080"), ("origin", origin)],
            )
            .await?
            .status(),
            StatusCode::NO_CONTENT
        );
    }
    assert_eq!(fixture.mutations.load(Ordering::SeqCst), 10);
    Ok(())
}

#[tokio::test]
async fn opt_in_rejects_missing_duplicate_and_malformed_hosts_before_dispatch() -> Result<()> {
    let fixture = setup("0.0.0.0:3080", true).await?;
    for path in ["/healthz", "/library", "/api/v1/extension"] {
        let method = if path == "/api/v1/extension" {
            "POST"
        } else {
            "GET"
        };
        let mut cases = vec![
            vec![],
            vec![("host", "folio.home:3080"), ("host", "other.example")],
        ];
        for host in [
            "",
            "user@folio.home:3080",
            "folio.home:3080/path",
            "http://folio.home:3080",
            "folio.home:3080?query",
            "folio.home:invalid",
            "folio.home:65536",
            "[::1",
            "folio home",
            "folio.home,other.example",
        ] {
            cases.push(vec![("host", host)]);
        }
        for headers in cases {
            assert_eq!(
                call(&fixture.app, method, path, &headers).await?.status(),
                StatusCode::FORBIDDEN,
                "{path} {headers:?}"
            );
        }
    }
    let request = Request::builder()
        .uri("/healthz")
        .header("host", HeaderValue::from_bytes(b"\xff")?)
        .body(Body::empty())?;
    assert_eq!(
        fixture.app.clone().oneshot(request).await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(fixture.mutations.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn arbitrary_hosts_preserve_origin_checks_and_ignore_forwarded_claims() -> Result<()> {
    let fixture = setup("0.0.0.0:3080", true).await?;
    for origin in [
        "http://attacker.example",
        "http://folio.home:3081",
        "http://folio.home:3080/path",
        "http://folio.home:3080/",
        "http://folio.home:3080?query",
        "http://user@folio.home:3080",
        "ftp://folio.home:3080",
        "null",
    ] {
        assert_eq!(
            call(
                &fixture.app,
                "POST",
                "/api/v1/extension",
                &[
                    ("host", "folio.home:3080"),
                    ("origin", origin),
                    ("forwarded", "host=attacker.example;proto=http"),
                    ("x-forwarded-host", "attacker.example"),
                    ("x-forwarded-proto", "http"),
                ],
            )
            .await?
            .status(),
            StatusCode::FORBIDDEN,
            "{origin}"
        );
    }
    for path in ["/healthz", "/library", "/api/v1/extension"] {
        assert_eq!(
            call(
                &fixture.app,
                "POST",
                path,
                &[
                    ("host", "folio.home:3080"),
                    ("sec-fetch-site", "cross-site")
                ],
            )
            .await?
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                &fixture.app,
                "POST",
                path,
                &[
                    ("host", "folio.home:3080"),
                    ("origin", "http://folio.home:3080"),
                    ("origin", "http://folio.home:3080"),
                ],
            )
            .await?
            .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(fixture.mutations.load(Ordering::SeqCst), 0);
    Ok(())
}
