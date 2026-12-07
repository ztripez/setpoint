// @locus component: setpoint.server

//! MCP tools delegate to the same registered stores, admission, and history as REST.

use std::{
    future::{Future, ready},
    num::NonZeroU64,
};

use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    handler::server::{router::tool::ToolRouter, tool::ToolCallContext, wrapper::Parameters},
    model::{
        CacheScope, CallToolRequestParams, CallToolResponse, CallToolResult,
        GetPromptRequestParams, GetPromptResponse, Implementation, ListPromptsResult,
        ListResourceTemplatesResult, ListToolsResult, PaginatedRequestParams, PromptsCapability,
        ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse, ResourcesCapability,
        ServerCapabilities, ServerConfig,
    },
    service::RequestContext,
    tool, tool_handler, tool_router,
};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use setpoint::{CancellationToken, ResourceId};

use crate::{
    Error, NoArguments, Registry, ResourceAccess,
    error::{ApiError, resource},
    history::{self, HistoryQuery},
    mcp_resources,
};

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct KindArguments {
    /// Registered resource kind, discovered with `setpoint_kinds`.
    kind: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ResourceArguments {
    /// Registered resource kind, discovered with `setpoint_kinds`.
    kind: String,
    /// Store-assigned resource identity.
    uid: ResourceId,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct CreateArguments {
    /// Registered resource kind, discovered with `setpoint_kinds`.
    kind: String,
    /// Complete desired state conforming to the kind's `setpoint_schema` result.
    spec: Value,
    /// Optional display label; labels are not unique identities.
    name: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct UpdateArguments {
    /// Registered resource kind, discovered with `setpoint_kinds`.
    kind: String,
    /// Store-assigned resource identity.
    uid: ResourceId,
    /// Revision from the current resource envelope; stale revisions are rejected.
    expected_revision: NonZeroU64,
    /// Complete replacement desired state conforming to `setpoint_schema`.
    spec: Value,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct DeleteArguments {
    /// Registered resource kind, discovered with `setpoint_kinds`.
    kind: String,
    /// Store-assigned resource identity.
    uid: ResourceId,
    /// Revision from the current resource envelope; stale revisions are rejected.
    expected_revision: NonZeroU64,
}

/// A session's tool handler over the application's authoritative registry.
#[derive(Clone)]
pub(super) struct McpHandler {
    registry: Registry,
    shutdown: CancellationToken,
    tool_router: ToolRouter<Self>,
}

impl McpHandler {
    /// Share the existing registrations and stop token without starting controllers.
    pub(super) fn new(registry: Registry, shutdown: CancellationToken) -> Result<Self, Error> {
        let mut tool_router = Self::tool_router();
        for operation in &registry.operations {
            if tool_router.has_route(operation.tool.name()) {
                return Err(Error::Invalid(format!(
                    "duplicate MCP tool: {}",
                    operation.tool.name()
                )));
            }
            tool_router.add_route(operation.tool.clone());
        }
        Ok(Self {
            registry,
            shutdown,
            tool_router,
        })
    }

    async fn dispatch<T>(
        &self,
        cancellation: CancellationToken,
        reply: impl Future<Output = Result<T, ErrorData>>,
    ) -> Result<T, ErrorData> {
        // The transport can finish before a spawned handler does. Stop the
        // pending future without rolling back effects that already committed.
        tokio::select! {
            biased;
            () = self.shutdown.cancelled() => {
                Err(ErrorData::internal_error("Server is shutting down", None))
            }
            () = cancellation.cancelled() => {
                Err(ErrorData::internal_error("MCP request was cancelled", None))
            }
            response = reply => response,
        }
    }
}

#[tool_router]
impl McpHandler {
    #[tool(
        description = "Discover registered Setpoint resource kinds and their module-owned descriptions.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    fn setpoint_kinds(&self, Parameters(_arguments): Parameters<NoArguments>) -> CallToolResult {
        CallToolResult::structured(json!(self.registry.kinds()))
    }

    #[tool(
        description = "Read JSON Schema generated from a registered kind's canonical Rust spec type. Consult it before creating or replacing a spec.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    fn setpoint_schema(&self, Parameters(arguments): Parameters<KindArguments>) -> CallToolResult {
        result(resource(&self.registry, &arguments.kind).map(ResourceAccess::schema))
    }

    #[tool(
        description = "List authoritative resource envelopes for a registered kind, including resources awaiting deletion cleanup.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn setpoint_list(
        &self,
        Parameters(arguments): Parameters<KindArguments>,
    ) -> CallToolResult {
        result(async { Ok(resource(&self.registry, &arguments.kind)?.list().await?) }.await)
    }

    #[tool(
        description = "Read one authoritative resource envelope, including its desired spec, observed status, revision, and deletion metadata.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn setpoint_get(
        &self,
        Parameters(arguments): Parameters<ResourceArguments>,
    ) -> CallToolResult {
        result(
            async {
                Ok(resource(&self.registry, &arguments.kind)?
                    .get(arguments.uid)
                    .await?)
            }
            .await,
        )
    }

    #[tool(
        description = "Admit a complete desired spec and create a resource with store-assigned identity. Controllers reconcile asynchronously and may affect external systems; creation does not prove convergence. Repeated calls create distinct resources.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn setpoint_create(
        &self,
        Parameters(arguments): Parameters<CreateArguments>,
    ) -> CallToolResult {
        result(
            async {
                Ok(resource(&self.registry, &arguments.kind)?
                    .create(arguments.spec, arguments.name)
                    .await?)
            }
            .await,
        )
    }

    #[tool(
        description = "Admit and replace a resource's complete desired spec at its current expected_revision. Rejects stale revisions and deleting resources. Controllers reconcile asynchronously and may affect external systems; status and finalizers cannot be written here.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = true
        )
    )]
    async fn setpoint_update(
        &self,
        Parameters(arguments): Parameters<UpdateArguments>,
    ) -> CallToolResult {
        result(
            async {
                Ok(resource(&self.registry, &arguments.kind)?
                    .update(
                        arguments.uid,
                        arguments.expected_revision.get(),
                        arguments.spec,
                    )
                    .await?)
            }
            .await,
        )
    }

    #[tool(
        description = "Request irreversible resource deletion at its current expected_revision. Finalizers retain the resource until controller cleanup completes; this never force-removes finalizers. A null result means removal completed, otherwise the returned envelope records pending deletion.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = true
        )
    )]
    async fn setpoint_delete(
        &self,
        Parameters(arguments): Parameters<DeleteArguments>,
    ) -> CallToolResult {
        result(
            async {
                Ok(resource(&self.registry, &arguments.kind)?
                    .delete(arguments.uid, arguments.expected_revision.get())
                    .await?)
            }
            .await,
        )
    }

    #[tool(
        description = "Read durable resource event history, including deleted subjects. Optional filters: kind, uid (requires kind), level. Limit defaults to 100 and must be 1..=500. Returns newest-first events and a truncation indicator; cross-kind ordering does not establish causality.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn setpoint_history(
        &self,
        Parameters(arguments): Parameters<HistoryQuery>,
    ) -> CallToolResult {
        result(
            history::read(&self.registry, arguments)
                .await
                .map(|history| json!(history)),
        )
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for McpHandler {
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let cancellation = context.ct.clone();
        let call = ToolCallContext::new(self, request, context);
        self.dispatch(cancellation, self.tool_router.call(call))
            .await
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<ListToolsResult, ErrorData>> {
        let supports_cache_hints = context
            .protocol_version()
            .is_some_and(|version| version >= ProtocolVersion::V_2026_07_28);
        let mut result = ListToolsResult::with_all_items(self.tool_router.list_all());
        result.ttl_ms = supports_cache_hints.then_some(0);
        result.cache_scope = supports_cache_hints.then_some(CacheScope::Public);
        ready(Ok(result))
    }

    fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<ListResourceTemplatesResult, ErrorData>> {
        ready(Ok(mcp_resources::templates(&self.registry)))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        self.dispatch(context.ct, async {
            Ok(mcp_resources::read(&self.registry, request.uri)
                .await?
                .into())
        })
        .await
    }

    fn list_prompts(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<ListPromptsResult, ErrorData>> {
        ready(Ok(ListPromptsResult::with_all_items(
            self.registry
                .prompts
                .values()
                .map(|prompt| prompt.descriptor.clone())
                .collect(),
        )))
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, ErrorData> {
        self.dispatch(context.ct, async {
            let prompt = self
                .registry
                .prompts
                .get(&request.name)
                .ok_or_else(|| ErrorData::invalid_params("Unknown MCP prompt", None))?;
            (prompt.render)(request.arguments.unwrap_or_default())
                .await
                .map(Into::into)
                .map_err(|error| ErrorData::from(ApiError::from(error)))
        })
        .await
    }

    fn get_info(&self) -> ServerConfig {
        let mut capabilities = ServerCapabilities::builder().enable_tools().build();
        if !self.registry.mcp_resources.is_empty() {
            capabilities.resources = Some(ResourcesCapability::default());
        }
        if !self.registry.prompts.is_empty() {
            capabilities.prompts = Some(PromptsCapability::default());
        }
        ServerConfig::new(capabilities)
            .with_server_info(Implementation::new("setpoint", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Discover kinds and read their schemas before submitting specs. Tools share the application's authoritative stores and admission policies. Writes change desired state; inspect status and history for asynchronous reconciliation results.",
            )
    }
}

pub(super) fn result(value: Result<Value, ApiError>) -> CallToolResult {
    match value {
        Ok(value) => CallToolResult::structured(value),
        Err(error) => CallToolResult::structured_error(json!({
            "error": {
                "code": error.code,
                "message": error.message,
            },
        })),
    }
}
