# WASM media labels

This runnable consumer turns captured ffprobe container tags into a display label
using a local WebAssembly component. Setpoint owns the durable request, generation,
revision, retry schedule, and status. The component owns only the label policy.
There are no kernel changes or OCI dependencies.

The supplied policies produce `artist — title` and `title — artist` from the same
tag snapshot. Missing, empty, or case-ambiguous artist/title tags fail visibly.
They never invent metadata or rename media files. Tags are snapshots taken by `add`;
this consumer does not continuously inspect the original media file.

## Build and run

Requires Rust 1.93 or later and native ffprobe (ffmpeg is useful for fixtures).
Wasmtime 45.0.3 is the compatible host dependency selected for this toolchain.

From the repository root:

```sh
rustup target add wasm32-unknown-unknown
scripts/build-wasm-components.sh
cargo build --locked -p setpoint-wasm-labels

# Select a media file containing artist and title container tags.
target/debug/setpoint-wasm-labels /tmp/labels.sqlite add \
  target/wasm-components/artist-first.wasm /path/to/song.flac
# Save the printed request UUID, then start the controller.
target/debug/setpoint-wasm-labels /tmp/labels.sqlite run
```

From another terminal:

```sh
target/debug/setpoint-wasm-labels /tmp/labels.sqlite show
target/debug/setpoint-wasm-labels /tmp/labels.sqlite replace \
  <request-uuid> target/wasm-components/title-first.wasm
target/debug/setpoint-wasm-labels /tmp/labels.sqlite show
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

Set `CARGO_TARGET_DIR` before both building and testing to put artifacts elsewhere.
For example, `export CARGO_TARGET_DIR=/tmp/setpoint-build`; substitute that path for
`target` in the commands above. The build script puts components in its
`wasm-components/` directory and core guest builds in `guest/`.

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
