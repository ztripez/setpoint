// @locus component: setpoint.server

//! One typed application operation, bound to REST and MCP at startup.

use std::{future::Future, sync::Arc};

use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::{Method, StatusCode, Uri},
    routing::{MethodFilter, MethodRouter, get, on},
};
#[cfg(feature = "mcp")]
use rmcp::{
    handler::server::router::tool::ToolRoute,
    model::{Tool, ToolAnnotations},
};
use schemars::JsonSchema;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
#[cfg(feature = "mcp")]
use serde_json::json;

#[cfg(feature = "mcp")]
use crate::mcp::{McpHandler, result};
use crate::{Error, Registry, ServerState, decode, error::ApiError, registry::decode_input};

/// REST binding and optional MCP metadata for one application operation.
#[derive(Clone, Debug)]
pub struct Operation {
    /// HTTP method. GET reads query fields and other supported methods read a JSON object.
    pub method: Method,
    /// Static path relative to `/api/v1`, starting with a slash.
    pub path: &'static str,
    /// Stable name published through MCP tool discovery when `mcp` is enabled.
    pub tool: &'static str,
    /// Description of what the operation reads or changes.
    pub description: &'static str,
}

/// Empty, strictly decoded input for operations with no arguments.
#[derive(Debug, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoArguments {}

#[derive(Clone)]
pub(super) struct RegisteredOperation {
    pub(super) binding: Operation,
    pub(super) rest: MethodRouter<ServerState>,
    #[cfg(feature = "mcp")]
    pub(super) tool: ToolRoute<McpHandler>,
}

impl Registry {
    /// Add a REST operation and, with the `mcp` feature, an MCP tool.
    ///
    /// The handler owns domain validation and access decisions. It runs under
    /// the host's transport request policy and returns the same data and domain
    /// errors to both clients. Argument schemas come from `I`. The output is
    /// returned directly by REST and as `structuredContent.result` by MCP.
    /// # Errors
    /// Returns an error for duplicate or invalid bindings. MCP also requires an
    /// object input schema.
    pub fn register_operation<I, O, H, F>(
        &mut self,
        binding: Operation,
        handler: H,
    ) -> Result<(), Error>
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize,
        H: Fn(I) -> F + Send + Sync + 'static,
        F: Future<Output = Result<O, Error>> + Send + 'static,
    {
        if (cfg!(feature = "mcp") && binding.tool.trim().is_empty())
            || !static_path(binding.path)
            || crate::http::reserved_path(binding.path)
            || self.operations.iter().any(|existing| {
                (cfg!(feature = "mcp") && existing.binding.tool == binding.tool)
                    || (existing.binding.path == binding.path
                        && existing.binding.method == binding.method)
            })
        {
            return Err(Error::Invalid(format!(
                "invalid or duplicate operation binding {} {} ({})",
                binding.method, binding.path, binding.tool
            )));
        }
        let filter = MethodFilter::try_from(binding.method.clone())
            .map_err(|error| Error::Invalid(error.to_string()))?;
        let read_only = binding.method == Method::GET;
        let handler = Arc::new(handler);
        let rest = rest_route(filter, read_only, handler.clone());
        #[cfg(feature = "mcp")]
        let tool = {
            let schema = schemars::schema_for!(I).to_value();
            let input = schema
                .as_object()
                .filter(|object| object.get("type").and_then(Value::as_str) == Some("object"))
                .ok_or_else(|| {
                    Error::Invalid("operation arguments must have an object schema".into())
                })?;
            let tool = Tool::new(binding.tool, binding.description, input.clone())
                .with_annotations(
                    ToolAnnotations::new()
                        .read_only(read_only)
                        .destructive(!read_only)
                        .idempotent(read_only),
                );
            ToolRoute::new_dyn(tool, move |context| {
                let handler = handler.clone();
                Box::pin(async move {
                    let input = decode(Value::Object(context.arguments.unwrap_or_default()))
                        .map_err(|error| ApiError::bad_request(error.to_string()));
                    let output = invoke(input, &*handler)
                        .await
                        .map(|value| json!({"result": value}));
                    Ok(result(output).into())
                })
            })
        };
        self.operations.push(RegisteredOperation {
            binding,
            rest,
            #[cfg(feature = "mcp")]
            tool,
        });
        Ok(())
    }
}

fn static_path(path: &str) -> bool {
    path.starts_with('/')
        && path.parse::<Uri>().is_ok_and(|uri| uri.path() == path)
        && path
            .split('/')
            .all(|segment| !segment.starts_with([':', '*']) && !segment.contains(['{', '}']))
}

fn rest_route<I, O, H, F>(
    filter: MethodFilter,
    read_only: bool,
    handler: Arc<H>,
) -> MethodRouter<ServerState>
where
    I: DeserializeOwned + Send + 'static,
    O: Serialize,
    H: Fn(I) -> F + Send + Sync + 'static,
    F: Future<Output = Result<O, Error>> + Send + 'static,
{
    if read_only {
        get(move |State(state): State<ServerState>, uri: Uri| {
            let handler = handler.clone();
            async move {
                let query = form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes());
                let input = decode_input(serde_urlencoded::Deserializer::new(query), |error| {
                    Error::Invalid(error.to_string())
                })
                .map_err(|error| ApiError::bad_request(error.to_string()));
                rest_result(state, invoke(input, &*handler)).await
            }
        })
    } else {
        on(
            filter,
            move |State(state): State<ServerState>, body: Result<Json<Value>, JsonRejection>| {
                let handler = handler.clone();
                async move {
                    let Json(body) = body.map_err(|error| crate::http::json_error(&error))?;
                    let input =
                        decode(body).map_err(|error| ApiError::bad_request(error.to_string()));
                    rest_result(state, invoke(input, &*handler)).await
                }
            },
        )
    }
}

async fn rest_result(
    state: ServerState,
    call: impl Future<Output = Result<Value, ApiError>>,
) -> Result<Json<Value>, ApiError> {
    tokio::select! {
        biased;
        () = state.shutdown.cancelled() => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE, "shutting_down", "Server is shutting down"
        )),
        output = call => output.map(Json),
    }
}

async fn invoke<I, O, F>(
    input: Result<I, ApiError>,
    handler: &impl Fn(I) -> F,
) -> Result<Value, ApiError>
where
    O: Serialize,
    F: Future<Output = Result<O, Error>>,
{
    let output = handler(input?).await?;
    serde_json::to_value(output).map_err(|error| {
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            error.to_string(),
        )
    })
}
