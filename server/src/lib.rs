// @locus component: setpoint.server

//! Shared REST and SSE hosting over canonical Setpoint resources.
//!
//! Applications supply stores, descriptions, admission policies, and controllers.
//! Enable the `mcp` feature to add MCP over Streamable HTTP to the same
//! registry, REST API, SSE, and frontend serving.
mod error;
mod events;
mod history;
mod http;
#[cfg(feature = "mcp")]
mod mcp;
#[cfg(feature = "mcp")]
mod mcp_resources;
mod operations;
#[cfg(feature = "mcp")]
mod prompts;
mod registry;
mod security;
mod serve;

use axum::{Json, Router, extract::DefaultBodyLimit, middleware, routing::get};
pub use operations::{NoArguments, Operation};
pub use registry::{Admission, Error, Kind, Registry, ResourceAccess, decode};
#[cfg(feature = "mcp")]
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
};
pub use serve::{ServeError, serve};
use setpoint::CancellationToken;
use std::{net::SocketAddr, path::PathBuf};
use tower_http::services::{ServeDir, ServeFile};

const MAX_REQUEST_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
struct ServerState {
    registry: Registry,
    shutdown: CancellationToken,
}

/// Browser hosting options over the same resource API.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Built frontend directory containing a regular `index.html` file.
    pub ui_directory: Option<PathBuf>,
    /// Exact additional HTTP loopback origin, without credentials/path/trailing slash.
    /// This supports a development proxy and does not enable CORS.
    pub development_origin: Option<String>,
    /// Accept any valid Host authority and allow non-loopback listeners.
    /// Browser origins must still match the request Host or an explicitly allowed
    /// origin. Defaults to false, preserving the loopback Host/origin policy.
    pub allow_any_host: bool,
    /// Additional application routes under `/api/v1`, protected by the same policy.
    /// Paths must not overlap the built-in resource endpoints.
    pub api_routes: Router,
}

/// Build the shared API and optional static frontend over registered stores.
///
/// Unknown `/api` routes always return JSON errors, including when SPA fallback
/// is enabled. With the `mcp` feature, `/mcp` exposes the same registered stores
/// over Streamable HTTP. SSE and MCP requests close on `shutdown`.
/// Callers own controller startup and
/// must apply the same shutdown token to their serving lifecycle.
/// # Panics
/// Axum rejects extension routes that overlap the built-in API paths.
/// # Errors
/// Rejects non-loopback listeners unless [`Options::allow_any_host`] is enabled,
/// invalid development origins, conflicting tool names, or missing frontend files.
pub async fn router(
    registry: Registry,
    address: SocketAddr,
    options: Options,
    shutdown: CancellationToken,
) -> Result<Router, Error> {
    let policy =
        security::Policy::new(address, options.development_origin, options.allow_any_host)?;
    #[cfg(feature = "mcp")]
    let mcp = {
        let handler = mcp::McpHandler::new(registry.clone(), shutdown.child_token())?;
        StreamableHttpService::new(
            move || Ok(handler.clone()),
            NeverSessionManager::default().into(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(false)
                .with_json_response(true)
                .with_cancellation_token(shutdown.child_token())
                .with_max_request_body_bytes(MAX_REQUEST_BYTES)
                // The outer Setpoint policy validates Host and Origin for every route.
                .disable_allowed_hosts(),
        )
    };
    let mut shared = http::routes();
    for operation in &registry.operations {
        shared = shared.route(operation.binding.path, operation.rest.clone());
    }
    let state = ServerState { registry, shutdown };
    let api = Router::new()
        .nest(
            "/v1",
            shared
                .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
                .with_state(state)
                .merge(options.api_routes),
        )
        .fallback(http::not_found);
    let mut routes = Router::new().nest("/api", api).route(
        "/healthz",
        get(|| async { Json(serde_json::json!({"status":"ok"})) }),
    );
    #[cfg(feature = "mcp")]
    {
        routes = routes.route_service("/mcp", mcp);
    }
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
