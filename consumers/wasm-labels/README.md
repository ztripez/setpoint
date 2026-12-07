# setpoint-wasm-labels

This runnable consumer turns captured ffprobe container tags into a display label
using a local WebAssembly component. Setpoint owns the durable request, generation,
revision, retry schedule, and status. The component owns only the label policy.

The supplied policies produce `artist — title` and `title — artist` from the same
tag snapshot. Missing, empty, or case-ambiguous artist/title tags fail visibly.
They never invent metadata or rename media files. Tags are snapshots taken by `add`;
this consumer does not continuously inspect the original media file.

## Build and run

This example runs from a Setpoint source checkout. It requires Rust 1.93 or later
and native `ffprobe`. Set `CARGO_TARGET_DIR` to an external build directory.

From the repository root:

```sh
rustup target add wasm32-unknown-unknown
scripts/build-wasm-components.sh
cargo build --locked -p setpoint-wasm-labels

demo_dir=$(mktemp -d)
media_file=/path/to/song.flac
request_id=$("$CARGO_TARGET_DIR/debug/setpoint-wasm-labels" "$demo_dir/labels.sqlite" add \
  "$CARGO_TARGET_DIR/wasm-components/artist-first.wasm" "$media_file")
printf 'Request %s in %s\n' "$request_id" "$demo_dir/labels.sqlite"
"$CARGO_TARGET_DIR/debug/setpoint-wasm-labels" "$demo_dir/labels.sqlite" run
```

With the controller running, open a second terminal, set `demo_dir` and
`request_id` to the printed values, and run:

```sh
"$CARGO_TARGET_DIR/debug/setpoint-wasm-labels" "$demo_dir/labels.sqlite" show
"$CARGO_TARGET_DIR/debug/setpoint-wasm-labels" "$demo_dir/labels.sqlite" replace \
  "$request_id" "$CARGO_TARGET_DIR/wasm-components/title-first.wasm"
"$CARGO_TARGET_DIR/debug/setpoint-wasm-labels" "$demo_dir/labels.sqlite" show
```

Replacement updates desired state with the selected path and exact SHA-256. The
running host evaluates the new component without rebuilding or restarting. The
result records its digest and observed generation. An old Ready result is stale
until `status.observed_generation == metadata.generation`. Status commits use the
input snapshot's revision, so changed intent or deletion rejects stale results.

Run exactly one controller process per database. Ctrl-C drains active calls and
preserves retry schedules. Killing and restarting the process repeats unfinished
pure evaluations. A completed current result is reused without rereading the
component. A changed or missing file cannot alter an existing observation; future
evaluations fail unless the bytes match the recorded digest. Restore the pinned
file to recover, or explicitly use `replace` to select different content.

`delete <request-uuid>` removes only the request. The consumer has no external
cleanup obligations; media and component files are never deleted.

The build script writes the components to `$CARGO_TARGET_DIR/wasm-components`
and keeps guest build files in `$CARGO_TARGET_DIR/guest`.

## Extension boundary

[`transform.wit`](../../extensions/wasm/wit/transform.wit) defines the provisional
`setpoint:extension@0.1.0` world: `run(bytes) -> result<bytes, string>`. This consumer's
input is a JSON object of string tag values; output is a JSON string. These payloads
belong to the consumer, not to the Setpoint store schema. The host checks the export
signature. There is no manifest negotiation or promise of a stable extension ABI.

The guest is ordinary Rust compiled for `wasm32-unknown-unknown`, then encoded and
validated by the [module toolchain](../../tools/cargo-setpoint/README.md). The build
script is a reference-policy wrapper around `cargo setpoint build`. Its generated canonical ABI bindings are the only
module allowed unsafe exports; handwritten guest code denies unsafe code. Native
host and consumer crates retain the workspace's unsafe-code prohibition.

The optional [`setpoint-wasm`](../../extensions/wasm/src/lib.rs) crate has no
Setpoint dependency. It provides only execution, so other consumers can define
their own payload contracts without gaining access to Setpoint internals.

## Execution limits

Each call uses a fresh Wasmtime instance and an empty linker. Components cannot
import filesystem, network, environment, clock, process, resource-store, or other
host services. Required imports are rejected at instantiation.

- Component file: at most 8 MiB; SHA-256 verified over the same bytes compiled.
- Input, output, and guest diagnostic: at most 64 KiB each.
- Guest: 2 million fuel units, one memory capped at 16 MiB, one table capped at
  10,000 elements, and one core instance. Memory growth past the cap traps.
- Host: two admitted compilations/executions per shared host; blocking workers
  keep compilation and guest execution off the async executor.
- Consumer: output must decode to a nonempty JSON string no longer than 1,024
  bytes, with no control characters.

Dropping an awaiter does not abort an already-started blocking worker. It retains
its admission permit and ends when execution returns or exhausts fuel. Fuel is not
a wall-clock deadline and does not bound compiler memory/time or filesystem
latency. Component paths must refer to ordinary locally managed files. This is a
local extension prototype, not a hostile multi-tenant compilation service.

Traps, rejected input, invalid output, and digest mismatches become persisted
Blocked status and use Setpoint's existing error backoff. A failing component does
not terminate the runtime or mutate other requests. No guest heap is persisted;
restart recovery reruns a pure function from the authoritative request.

## Verification

```sh
scripts/build-wasm-components.sh
cargo test --locked -p setpoint-wasm -p setpoint-wasm-labels
```

Tests execute real Rust-built components, replace policy while the runtime is
running, reopen SQLite, preserve retry deadlines, reject stale success/failure,
and ensure deleted requests stay deleted. Adversarial component fixtures exercise
infinite loops, traps, excess memory, forbidden imports, incompatible binaries,
oversized payloads, invalid labels, and digest changes. A CLI test captures real
ffprobe tags, replaces the policy live, kills the controller process, and verifies
recovery against updated intent. Missing built components
fail tests with the build command rather than silently skipping coverage.
