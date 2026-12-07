# setpoint-server

Host typed Setpoint resources over REST and server-sent events (SSE). Enable
the `mcp` feature to expose the same registered stores over the Model Context
Protocol. Applications provide the storage, admission rules, and reconciliation
runtime. This crate handles HTTP requests, routing, and shutdown.

## Quickstart

Use Rust 1.93 or later. Run `cargo new resource-server`, enter the new
directory, and add these dependencies to `Cargo.toml`.

```toml
[dependencies]
schemars = "1"
serde = { version = "1", features = ["derive"] }
setpoint = "0.1"
setpoint-server = "0.1"
tokio = { version = "1", features = ["macros", "net", "rt-multi-thread"] }
```

Save this as `src/main.rs`. It serves an in-memory store for notes on loopback.

```rust
use std::{convert::Infallible, sync::Arc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use setpoint::{CancellationToken, MemoryStore, ResourceSpec};
use setpoint_server::{Options, Registry, router, serve};
use tokio::net::TcpListener;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
struct Note {
    text: String,
}

impl ResourceSpec for Note {
    const KIND: &'static str = "example.Note";
    type Status = ();
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::<Note>::new()?);
    let mut registry = Registry::default();
    registry.register(store, "A short note", Ok)?;

    let listener = TcpListener::bind("127.0.0.1:3080").await?;
    let shutdown = CancellationToken::new();
    let app = router(
        registry,
        listener.local_addr()?,
        Options::default(),
        shutdown.clone(),
    )
    .await?;
    serve(listener, app, shutdown, |_| async {
        Ok::<(), Infallible>(())
    })
    .await?;
    Ok(())
}
```

Run `cargo run`. From another terminal, create and list a note.

```sh
base=http://127.0.0.1:3080
curl -fsS -X POST "$base/api/v1/resources?kind=example.Note" \
  -H 'Content-Type: application/json' --data '{"spec":{"text":"Hello"}}'
curl -fsS "$base/api/v1/resources?kind=example.Note"
```

The list contains the new resource with its UID, revision, spec, and status
envelope. A real application supplies its controller future to `serve` and
cancels the shared token during shutdown.

## Cargo features

The default build includes REST, SSE, resource admission, and static frontend
serving. Set `setpoint-server = { version = "0.1", features = ["mcp"] }` to add
Streamable HTTP, MCP tool bindings, native resources, and prompts.

## Registration and hosting

Create a `Registry` and call `register(store, description, admission)` for each
canonical resource spec. The spec needs `JsonSchema`; status does not. Each entry
holds the original typed store, with no parallel resource representation or second
storage connection. `store::<Spec, StoreType>()` recovers that same handle for
controller wiring. `resource(kind)` exposes the same admitted operations to CLI
clients. An unknown kind never opens a fallback store.

Admission implements `Admission<Spec>::prepare`, which can asynchronously validate
and normalize desired state before any mutation. Synchronous `Fn(Spec) ->
Result<Spec, Error>` policies also implement the trait. Policies own domain rules;
they must not write resources or acquire external outputs. JSON decoding rejects
unknown fields, including nested ignored fields. Descriptions come from registration
and JSON schemas derive from the canonical Rust spec type.

`router(registry, address, options, shutdown).await` builds the API. The options are:

* `ui_directory`: an optional built frontend directory containing `index.html`.
  Static files and SPA routes are served on the API's origin. Missing UI files fail
  startup; an unknown `/api` route always remains a JSON 404, never SPA HTML.
* `development_origin`: one exact additional HTTP loopback origin without
  credentials, path, query, or trailing slash. This supports a development proxy;
  it does not enable CORS.
* `allow_any_host`: accept any valid Host authority and permit non-loopback
  listeners. Browser origins must match the request Host over HTTP or HTTPS, or
  one of the explicitly permitted local/development origins. Defaults to `false`.
* `api_routes`: application-specific routes mounted under `/api/v1`, with the same
  Host/origin policy. Choose paths that do not overlap built-in routes.

Pass the resulting router and the same shutdown token to
`serve(listener, router, shutdown, |token| run_application(token)).await`. The
application owns controller composition. When the application future finishes successfully, HTTP stays available until
cancellation. Runtime/HTTP failure cancels the
peer and is returned. Shutdown closes SSE and MCP requests and drains active work for at most ten
seconds; a drain timeout is an error. Already-started blocking work can outlive a
dropped future, so the embedding host owns process termination. This library does
not acquire a database lock or establish distributed controller ownership.

## MCP endpoint

With `mcp` enabled, the shared router includes `/mcp` on the same listener, using the official Rust
MCP SDK's Streamable HTTP transport. Point an MCP client at, for example,
`http://127.0.0.1:3080/mcp`. No separate process, proxy, or application tool server
is required. Requests use the same Host/origin policy and 1 MiB body limit as REST.

The endpoint provides these tools over the existing registered stores:

| Tool | Arguments | Result |
| --- | --- | --- |
| `setpoint_kinds` | None | Registered kind names and module descriptions |
| `setpoint_schema` | `kind` | JSON Schema from the canonical desired-spec type |
| `setpoint_list` | `kind` | Authoritative resource envelopes |
| `setpoint_get` | `kind`, `uid` | One authoritative resource envelope |
| `setpoint_create` | `kind`, `spec`, optional `name` | Admitted resource with store-assigned identity |
| `setpoint_update` | `kind`, `uid`, `expected_revision`, `spec` | Admitted complete replacement at that revision |
| `setpoint_delete` | `kind`, `uid`, `expected_revision` | Deleting envelope while finalizers remain, or `null` after removal |
| `setpoint_history` | Optional `kind`, `uid`, `level`, `limit` | The same bounded history result as REST |

Discover kinds and read their schemas before submitting specs. The `spec` argument
is validated against its registered Rust type and admission policy, including
unknown-field rejection. Revisions must be positive. Tools cannot write status,
edit finalizers, or force deletion. Accepted writes change desired state;
controllers reconcile asynchronously. Read status and history to inspect results.

Successful tool results contain structured JSON and a text representation. Tool
execution failures set `isError: true` and return
`{ "error": { "code": "…", "message": "…" } }`, using the same domain error codes
as REST. Invalid tool arguments also fail visibly; unroutable protocol requests
use MCP errors. Tool annotations distinguish reads and mutations.

The transport is stateless: clients can initialize normally, but no session ID,
legacy SSE connection, replay buffer, or persistent client session is allocated.
Request/response operations prefer JSON replies. The server cancellation token
also governs MCP request tasks. MCP subscriptions and application-specific
`api_routes` are not exposed as tools. An empty registry reports no kinds;
applications must register only the stores they intend generic clients to access.
Cancellation drops pending async tool work; it does not roll back completed
mutations or blocking storage work already dispatched.

## Host extensions

Register a shared application operation once through `Registry::register_operation`.
Specify its REST method and static path under `/api/v1`, its MCP tool name and
description, and one typed async handler. Both surfaces use the handler's
validation, access decisions, and domain errors. A denied operation returns
`forbidden` over either protocol. GET arguments come from REST query fields
and other operations accept a JSON body. MCP uses a JSON argument object and
discovers its schema from the Rust input type. A successful shared tool returns
the REST response body under `structuredContent.result`.

A registered Setpoint kind already participates in generic REST and MCP tools.
Opt a kind into native MCP reads with `Registry::expose_mcp_resources`. Clients
can discover URI templates with `resources/templates/list` and fetch the same
resource envelope through `resources/read`. The URI has the form
`setpoint://resources/{uid}?kind=<encoded-kind>`. The server lists templates
without enumerating instances.

Register native MCP prompts with `Registry::register_mcp_prompt`. Prompt
renderers own argument validation. HTTP-specific features continue to use
`Options::api_routes`. Both use the shared listener's request policy.

For a shared operation with path `/catalog` and tool name `catalog_lookup`,
send `GET /api/v1/catalog?name=demo` over REST or call `catalog_lookup` with
`{"name":"demo"}` over MCP. The tool returns the same handler output under
`structuredContent.result`.

## REST contract

Resources serialize directly as canonical Setpoint envelopes: `metadata`, `spec`,
and `status`. Use URL-encoded kind strings. Collection responses are arrays unless
specified otherwise below.

| Method and path | Request / response |
| --- | --- |
| `GET /healthz` | `{"status":"ok"}` while serving |
| `GET /api/v1/kinds` | Array of `{ "kind": "…", "description": "…" }` |
| `GET /api/v1/schema?kind=…` | Canonical desired-spec JSON Schema |
| `GET /api/v1/resources?kind=…` | Current resource envelopes for a kind |
| `POST /api/v1/resources?kind=…` | Admit `{ "spec": …, "name": "optional label" }`; 201 with created resource |
| `GET /api/v1/resources/{uid}?kind=…` | Current resource; 404 if absent |
| `PUT /api/v1/resources/{uid}?kind=…` | Admit `{ "spec": …, "expected_revision": 4 }`; complete desired-spec replacement |
| `DELETE /api/v1/resources/{uid}?kind=…&expected_revision=4` | 204 if removed; 202 with resource if finalizers retain it |
| `GET /api/v1/history[?kind=…&uid=…&level=…&limit=…]` | `{ "events": […], "truncated": false }`, newest first |
| `GET /api/v1/events[?kind=…]` | SSE invalidations for all registered kinds or the selected kind |

Clients cannot write observations or finalizers. `name` on create is the only
caller-owned metadata input. Updates replace the full desired spec and require a
positive expected revision. Every mutation checks that revision, including no-ops.
A 409 requires rereading current state and resolving the conflict before an explicit
retry. Equal specs leave generation/revision unchanged. Compare
`status.observed_generation` with `metadata.generation` before treating observations
as current. Status and finalizers remain controller-owned, and activity survives
physical resource deletion.

History supports an optional exact kind, subject uid (requiring kind),
`level=Normal|Warning`, and limit 1–500 (default 100). Filters precede truncation.
Ordering is descending timestamp, then event UUID for stable ties. This is not a
cross-kind causal sequence or atomic snapshot. Resource lists and underlying event
reads remain unpaginated; a bounded history response does not promise bounded
storage-read cost or event retention. There is no HTTP event-writing endpoint.

Errors have `{ "error": { "code": "…", "message": "…" } }`. Codes are
`invalid_request` (400 malformed queries), `invalid_spec` (422 admission/decoding),
`unknown_kind`/`not_found` (404), `revision_conflict`/`deleting` (409),
`invalid_host`/`invalid_origin` (403), and `server_error` (500). JSON body failures
retain Axum's status, including 413 above 1 MiB and 415 for unsupported content type.
Unsupported methods return 405. Branch on status/code, not diagnostic prose.

## SSE synchronization

Subscribe before reading the initial snapshot. The server installs all watches
before sending initial `event: resync` with `{}`. Individual stores may also emit
initial resyncs, so clients tolerate repeated refresh requests.

* `invalidate` carries `{ "kind": "…", "uid": "…" }`: reread the resource or
  collection. A resource 404 means it was deleted.
* `resync` carries `{}` or `{ "kind": "…", "uid": null }`: reload the affected
  snapshot. Watch lag and SQLite changes through another connection cause resync.
* `server-error` carries a diagnostic string and closes the stream when a watch
  fails or unexpectedly ends.

Notifications are lossy hints, not resource payloads or a replayable activity log.
There are no event IDs or `Last-Event-ID` replay. Every reconnect requires a fresh
snapshot. Serialize/coalesce refreshes and preserve invalidations received during a
snapshot by scheduling another read. Keep the last successful data visibly stale
on disconnection. Keepalive comments arrive every 15 seconds. Standalone activity
appends do not publish resource notifications, so activity views also need polling.

## Local browser policy

By default only loopback listener addresses are accepted. Each request needs one
Host matching the bound address or `localhost` on the same port. Browser Origin
must match either of these or the configured development origin.

Applications can set `Options::allow_any_host` to `true` to accept arbitrary
hostnames and non-loopback listeners. Each request still needs one valid Host
authority without credentials. HTTP or HTTPS origins matching that request's Host
are accepted alongside the explicitly permitted local/development origins.
Duplicate Host/Origin headers and cross-site requests without an allowed Origin
remain rejected. Responses include `Cache-Control: no-store` and
`X-Content-Type-Options: nosniff`.

There is no authentication, TLS, or general CORS. Applications opting into any Host
also opt out of DNS rebinding protection; their listener determines network
reachability. Application extension routes use the same policy as built-in routes.

## API reference

See [setpoint-server on docs.rs](https://docs.rs/setpoint-server) for Rust types and
the feature requirements of each method.
