# setpoint-wasm

Run a digest-pinned WebAssembly component that implements Setpoint's byte-to-byte
transform interface. The host supplies input bytes and receives output bytes or a
guest diagnostic.

## Install

Use Rust 1.93 or later.

```sh
cargo add setpoint-wasm
```

## Run a component

1. Build a component implementing [transform.wit](https://github.com/ztripez/setpoint/blob/main/extensions/wasm/wit/transform.wit).
   [`cargo-setpoint`](https://crates.io/crates/cargo-setpoint) can scaffold and
   build one.
2. Create a [`Host`](https://docs.rs/setpoint-wasm/latest/setpoint_wasm/struct.Host.html)
   and validate the component against the SHA-256 digest recorded by its publisher.
3. Pass the same path and expected digest to `Host::run` with the input bytes.
   Decode and validate the returned bytes according to your application's contract.

## Execution limits

Each invocation uses a fresh instance. The host links no guest imports and limits
component size, memory, payload size, concurrency, and execution fuel. A digest
mismatch or a guest error is returned to the caller. A dropped caller future
does not interrupt an already-started blocking invocation.

See the [Rust API reference](https://docs.rs/setpoint-wasm).
