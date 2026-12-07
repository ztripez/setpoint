# media-label-guest

A WebAssembly transform that reads JSON container tags and returns a JSON display
label. It requires nonempty, unambiguous `artist` and `title` tags and returns an
error when either is missing. The default policy emits `artist — title`. The
`title-first` feature emits `title — artist`.

## Build

Run from the root of a Setpoint source checkout with Rust 1.93 or later and an
external `CARGO_TARGET_DIR`.

```sh
rustup target add wasm32-unknown-unknown
scripts/build-wasm-components.sh
```

The script writes `artist-first.wasm` and `title-first.wasm` under
`$CARGO_TARGET_DIR/wasm-components`. Each artifact implements Setpoint's
[transform interface](../../../extensions/wasm/wit/transform.wit). See the
[host example](../README.md) to execute the two policies.
