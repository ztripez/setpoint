//! Exercise the daemon's module catalog over REST and MCP with an in-memory store.

use anyhow::{Context, Result};
use serde_json::{Value, json};
use setpoint::{CancellationToken, MemoryStore};
use setpoint_module::Manifest;
use setpoint_server::{Options, Registry};
use std::sync::Arc;
use tokio::net::TcpListener;

use super::{Invocation, ModuleInfo, register_module_catalog};

#[tokio::test]
async fn module_catalog_is_discoverable_and_identical_over_rest_and_mcp() -> Result<()> {
    let manifest = Manifest::from_component("fixture".into(), "1.0.0".parse()?, b"fixture");
    let mut registry = Registry::default();
    registry.register(
        Arc::new(MemoryStore::<Invocation>::new()?),
        "Invocation",
        Ok,
    )?;
    register_module_catalog(
        &mut registry,
        vec![ModuleInfo {
            alias: "fixture".into(),
            manifest,
        }],
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let stop = CancellationToken::new();
    let app = setpoint_server::router(registry, address, Options::default(), stop.clone()).await?;
    let shutdown = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
    });
    let outcome: Result<()> = async {
        let client = reqwest::Client::new();
        let base = format!("http://{address}");
        let mcp_url = format!("{base}/mcp");
        let mcp = |method, params| {
            client
                .post(&mcp_url)
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-06-18")
                .json(&json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params}))
                .send()
        };
        let tools: Value = mcp("tools/list", json!({}))
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert!(
            tools["result"]["tools"]
                .as_array()
                .context("discovered tools")?
                .iter()
                .any(|tool| tool["name"] == "setpoint_modules")
        );

        let rest: Value = client
            .get(format!("{base}/api/v1/modules"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let mcp: Value = mcp(
            "tools/call",
            json!({"name":"setpoint_modules","arguments":{}}),
        )
        .await?
        .error_for_status()?
        .json()
        .await?;
        assert_eq!(rest[0]["alias"], "fixture");
        assert_eq!(mcp["result"]["isError"], false);
        assert_eq!(mcp["result"]["structuredContent"]["result"], rest);
        Ok(())
    }
    .await;
    stop.cancel();
    server.await??;
    outcome
}
