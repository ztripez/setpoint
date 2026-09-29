//! Shared loopback REST/SSE hosting over canonical Setpoint resources.
//!
//! Applications supply stores, descriptions, admission policies, and controllers.
//! This crate owns HTTP behavior and optional frontend serving, independently of
//! application domains, database selection, and WASM execution.
mod error;
mod events;
mod http;
mod registry;
mod security;
mod serve;

use axum::{Json, Router, middleware, routing::get};
pub use registry::{Admission, Error, Kind, Registry, ResourceAccess, decode};
pub use serve::{ServeError, serve};
use setpoint::CancellationToken;
use std::{net::SocketAddr, path::PathBuf};
use tower_http::services::{ServeDir, ServeFile};

#[derive(Clone)]
struct ServerState {
    registry: Registry,
    shutdown: CancellationToken,
}

/// Optional local browser hosting over the same resource API.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Built frontend directory containing a regular `index.html` file.
    pub ui_directory: Option<PathBuf>,
    /// Exact additional HTTP loopback origin, without credentials/path/trailing slash.
    /// This supports a development proxy and does not enable CORS.
    pub development_origin: Option<String>,
    /// Additional application routes under `/api/v1`, protected by the same policy.
    /// Paths must not overlap the built-in resource endpoints.
    pub api_routes: Router,
}

/// Build the shared API and optional static frontend over registered stores.
///
/// Unknown `/api` routes always return JSON errors, including when SPA fallback
/// is enabled. SSE closes on `shutdown`. Callers own controller startup and must
/// apply the same shutdown token to their serving lifecycle.
/// # Panics
/// Axum rejects extension routes that overlap the built-in API paths.
/// # Errors
/// Rejects non-loopback listeners, invalid origins, or missing frontend files.
pub async fn router(
    registry: Registry,
    address: SocketAddr,
    options: Options,
    shutdown: CancellationToken,
) -> Result<Router, Error> {
    let policy = security::Policy::new(address, options.development_origin)?;
    let state = ServerState { registry, shutdown };
    let api = Router::new()
        .nest(
            "/v1",
            http::routes().with_state(state).merge(options.api_routes),
        )
        .fallback(http::not_found);
    let mut routes = Router::new().nest("/api", api).route(
        "/healthz",
        get(|| async { Json(serde_json::json!({"status":"ok"})) }),
    );
    if let Some(directory) = options.ui_directory {
        let directory = tokio::fs::canonicalize(directory).await?;
        let index = directory.join("index.html");
        if !tokio::fs::metadata(&index).await?.is_file() {
            return Err(Error::Invalid(
                "frontend index.html must be a regular file".into(),
            ));
        }
        routes = routes.fallback_service(ServeDir::new(&directory).fallback(ServeFile::new(index)));
    } else {
        routes = routes.fallback(http::not_found);
    }
    Ok(routes.layer(middleware::from_fn_with_state(policy, security::check)))
}
