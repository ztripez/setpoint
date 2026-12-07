# setpoint-module

Read and verify a local Setpoint component bundle. A version-one bundle contains
`module.json` with the author's package version and pinned content identity, and
`module.wasm` with the executable bytes.

Add the library with `cargo add setpoint-module`. Call
[`verify`](https://docs.rs/setpoint-module/latest/setpoint_module/fn.verify.html)
with the bundle directory and a `setpoint_wasm::Host`. Verification checks
the manifest, size, digest, and component interface before returning the
manifest. It can instantiate the guest under host limits. Execution of the
exported transform is a separate call.

Use [cargo-setpoint](https://crates.io/crates/cargo-setpoint) to produce bundles.
See the [Rust API reference](https://docs.rs/setpoint-module).
