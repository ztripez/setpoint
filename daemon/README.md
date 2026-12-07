# setpoint-daemon

Run a local service that records WebAssembly invocation requests, reconciles
them, and returns their status over HTTP. Configure the module aliases and
bundles at startup. Each request pins the component's SHA-256 digest so it can
be retried against the same executable bytes.

## Run an echo module

Build a module using [`cargo-setpoint`](https://github.com/ztripez/setpoint/tree/main/tools/cargo-setpoint). The starter
echoes nonempty bytes, which makes this complete example easy to inspect. These
commands require Rust 1.93 or later, `jq`, `curl`, and the installed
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
[MCP endpoint contract](https://github.com/ztripez/setpoint/blob/main/server/README.md#mcp-endpoint) for tool names and arguments.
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

Repeat the resource read until `status.data.phase` is `ready`. The output
is the byte array for `hello`, and `status.observed_generation == metadata.generation`. A result with an
older observed generation is stale, including a previous `ready` result after a
spec edit. A failing attempt is `blocked` with its diagnostic and durable retries.
An unchanged failure does not append duplicate history on each retry.

## Cargo features

| Feature | Enables |
| --- | --- |
| `sqlite` (default) | Local SQLite store and `--database` |
| `postgres` | PostgreSQL store and `--postgres` |
| `mcp` | MCP at `/mcp` over the same registry |

Enable at least one backend. Features are additive, and a process selects one
backend at startup.

## PostgreSQL

Use `cargo install --locked setpoint-daemon --features postgres` to include both
database providers, or add `--no-default-features` for a PostgreSQL-only binary.

Use `--postgres /private/postgres-url` in place of `--database`. The latter
continues to select SQLite. See the [database guide](https://github.com/ztripez/setpoint/blob/main/docs/database-backplane.md)
for connection setup and offline migration.

## Shared HTTP contract

Read the catalog through `GET /api/v1/modules`. With `mcp` enabled, the
`setpoint_modules` tool uses the same handler. Native MCP resource templates
expose invocation reads through the same registry used by REST.

See the [server protocol reference](https://github.com/ztripez/setpoint/blob/main/server/README.md)
for resource writes, error responses, history, and SSE synchronization.

Each catalog entry contains its configured alias and bundle manifest.
`setpoint/Invocation.v1alpha1` is the resource kind. Requests contain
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

The API carries input and output as JSON arrays of bytes, each limited to 64 KiB.
The module defines what those bytes mean. Each call gets a fresh component
instance, up to 16 MiB of linear memory, and 2 million units of fuel. The host
admits two calls at a time. Components receive no filesystem, network, clock,
or store capabilities. See the [WASM host API](https://docs.rs/setpoint-wasm)
for the full limits. Compilation, execution, and database and filesystem
operations run on blocking workers.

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

## Rust API

Use `Daemon` to embed the same invocation service. It owns its store lock,
module catalog, and controller runtime until serving ends. Use
[`setpoint-server`](https://docs.rs/setpoint-server) if you are hosting your own
resource kinds. See the [daemon API reference](https://docs.rs/setpoint-daemon).
