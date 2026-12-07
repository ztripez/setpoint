# setpoint-module

Read and verify a local Setpoint component bundle. A version-one bundle contains
`module.json` with the package version and pinned content identity, and
`module.wasm` with the component bytes.

## Install

Use Rust 1.93 or later.

```sh
cargo add setpoint-module
```

## Verify a bundle

Build a bundle with [`cargo-setpoint`](https://crates.io/crates/cargo-setpoint).
Call [`verify`](https://docs.rs/setpoint-module/latest/setpoint_module/fn.verify.html)
with the bundle directory and a `setpoint_wasm::Host`. Verification checks
the manifest, size, digest, and component interface before returning a
`Manifest` containing the verified identity.

Verification can instantiate the guest under host limits. To execute the
exported transform, pass the verified digest to `setpoint_wasm::Host::run`.
Publishers choose how to establish trust in the manifest.

See the [Rust API reference](https://docs.rs/setpoint-module).
