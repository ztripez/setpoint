# Setpoint REST, SSE, and MCP daemon

`setpoint-daemon` runs a local controller backed by SQLite or PostgreSQL and exposes desired-state
operations and observations over HTTP, with an optional `/mcp` endpoint.
Its initial resource kind is
`setpoint/Invocation.v1alpha1`: a durable, pure invocation of an explicitly
configured WASM module. The generic HTTP registry can also expose application
stores through the library API. HTTP and module execution remain outside the kernel.

## Run

Build a module using [cargo-setpoint](../tools/cargo-setpoint/README.md). The starter
echoes nonempty bytes, which makes this complete example easy to inspect. These
commands require `jq`, `curl`, and the installed
`wasm32-unknown-unknown` Rust target:

```sh
cargo install --locked cargo-setpoint
cargo install --locked setpoint-daemon
rustup target add wasm32-unknown-unknown
work=$(mktemp -d)
cargo setpoint new "$work/echo-module"
artifact=$(cargo setpoint build --manifest-path "$work/echo-module/Cargo.toml")
setpoint-daemon --database "$work/state.sqlite" --module "echo=$artifact"
```

The process prints `http://127.0.0.1:3080` to stdout and logs to stderr. Use
`--listen 127.0.0.1:0` to choose an available port. The database parent directory
must exist. Module aliases can be repeated with additional `--module alias=bundle`
arguments; duplicate or empty aliases fail startup. An empty catalog permits
inspection of existing state but cannot admit new invocations.

With `cargo install --locked setpoint-daemon --features mcp`, an MCP client can connect to `http://127.0.0.1:3080/mcp` on this same listener.
The shared server exposes kind/schema discovery, resource CRUD, and history tools
over the daemon's admitted invocation store. Writes retain the revision, digest,
and module-admission rules used by REST. See the
[MCP endpoint contract](../server/README.md#mcp-endpoint) for tool names and arguments.
With `mcp` enabled, the catalog is also available as the `setpoint_modules` tool.

In another terminal:

```sh
base=http://127.0.0.1:3080
kind=setpoint/Invocation.v1alpha1
digest=$(curl -fsS "$base/api/v1/modules" | jq -r '.[] | select(.alias == "echo") | .manifest.component.sha256')
request=$(jq -nc --arg digest "$digest" '{name:"hello",spec:{module:"echo",sha256:$digest,input:[104,101,108,108,111]}}')
created=$(curl -fsS -X POST "$base/api/v1/resources?kind=$kind" \
  -H 'Content-Type: application/json' --data "$request")
uid=$(printf '%s' "$created" | jq -r .metadata.uid)
curl -fsS "$base/api/v1/resources/$uid?kind=$kind" | jq
curl -N "$base/api/v1/events?kind=$kind"
```

After reconciliation, `status.data.phase` is `ready`, output is the byte array for
`hello`, and `status.observed_generation == metadata.generation`. A result with an
older observed generation is stale, including a previous `ready` result after a
spec edit. A failing attempt is `blocked` with its diagnostic and durable retries.
An unchanged failure does not append duplicate history on each retry.

## Cargo features

| Feature | Enables |
| --- | --- |
| `sqlite` (default) | Local SQLite store and `--database` |
| `postgres` | PostgreSQL store and `--postgres` |
| `mcp` | MCP at `/mcp` over the same registry |

Enable at least one backend. The features are additive, and a process selects one
backend at startup. See the [Rust API reference](https://docs.rs/setpoint-daemon).

## PostgreSQL

Use `cargo install --locked setpoint-daemon --features postgres` to include both
database providers, or add `--no-default-features` for a PostgreSQL-only binary.

Use `--postgres /private/postgres-url` in place of `--database`. The latter
continues to select SQLite. See the [database guide](../docs/database-backplane.md)
for connection setup and offline migration.

## Shared HTTP contract

The module catalog is available through `GET /api/v1/modules` and the
`setpoint_modules` MCP tool. Native MCP resource templates also expose invocation
reads through the same resource registry used by REST.

The daemon uses [`setpoint-server`](../server/README.md) for REST, SSE, admission,
activity history, browser protection, and shutdown. The same implementation hosts
ARR. Read the shared guide for the full contract, including discovery descriptions,
canonical spec schemas, nested error envelopes, and filtered/bounded history.

The daemon adds `GET /api/v1/modules`, returning each configured alias and canonical
bundle manifest. `setpoint/Invocation.v1alpha1` is its built-in kind. Requests contain
`spec: { module, sha256, input }`; invalid aliases, pins, or inputs return 422 with
`error.code: "invalid_spec"`. Successful observations contain raw output bytes and
the executed SHA-256. Resource status remains controller-owned.

Use `--ui /path/to/dist` to serve a built frontend on the same origin, or
`--development-origin http://127.0.0.1:5173` for an explicit local development proxy.
Unknown API routes remain JSON 404s when frontend routing is enabled.

## Execution and ownership

The daemon and toolchain use the same `setpoint-module` bundle validator. At startup
it verifies descriptor version, component filename/size/hash, imports, and ABI.
Requests select a configured alias and its exact component SHA-256. The host checks
that digest again for every execution; modifying a bundle cannot redirect an
existing invocation. Reconfiguring an alias on restart cannot redirect an old
pending invocation either: it becomes blocked until desired state is explicitly
updated to an available pin. Already completed observations remain valid historical
results until their desired generation changes.

Input and output are raw JSON byte arrays limited to 64 KiB. Byte interpretation
belongs to the module/application. Components receive no filesystem, network,
clock, or store capabilities. The host bounds execution fuel, memory, and concurrent
calls; details are in [the execution limits](../consumers/wasm-labels/README.md#execution-limits). CPU-heavy
compilation/execution and database/filesystem operations run off async workers.

For SQLite, an advisory `<database>.daemon.lock` prevents two
daemon processes from owning the same canonical database path. Keep that sidecar
in place while a process is running. This is local process coordination, not a
distributed lease; other applications must not run controllers against this database
or bypass ownership through hard-link aliases. Lock files remain after shutdown,
but the operating system releases the lock on exit or process death. The PostgreSQL
host holds a named ownership lock on a dedicated database session.

Ctrl-C and SIGTERM stop HTTP admission and SSE, then drain active requests and
reconciliations with a ten-second deadline. A serving/runtime failure stops its peer
and exits unsuccessfully. A drain timeout is an error; already-started blocking
work can still finish while Tokio shuts down. Pure calls interrupted before their
status commit can safely repeat at restart. Successful status and activity commit
together. Editing/deleting a resource during execution prevents stale results from
committing through the normal revision check.

Only loopback listeners are allowed. Host and browser Origin are checked against
the listener authority and `localhost` on the same port. There is no authentication,
TLS, CORS, or public binding. Local processes are trusted. There are no
HTTP endpoints for arbitrary bundle paths, uploads, installation, or OCI fetching.

## Library integration and verification

For native application integration, use `setpoint-server` directly with existing
typed stores and asynchronous admission. It does not bring in a WASM host. The
standalone `Daemon` adds its invocation controller, catalog, and database ownership,
and consumes itself when serving to prevent duplicate runtime starts.

```sh
cargo test --locked -p setpoint-server -p setpoint-daemon --all-features
```

Tests cover canonical REST writes, conflicts, finalizer deletion, malformed writes,
body/host/origin limits, initial SSE/watch lag/shutdown, real TCP WASM execution,
SQLite restart, tampering, pinned replacement, durable failures, exclusive ownership,
and process kill/restart plus SIGTERM with an open SSE subscription (Unix).
