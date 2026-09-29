# MODULE_NAME

A pure Setpoint WASM module implementing the bundled `wit/transform.wit` contract.
Input and output are bytes; the starter echoes nonempty input unchanged. Replace
`transform` in `src/lib.rs` with application policy and update the test fixtures.
The host provides no filesystem, network, clock, environment, or store imports.

With `cargo-setpoint` installed:

```sh
rustup target add wasm32-unknown-unknown
cargo setpoint doctor
cargo fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo test --locked
artifact=$(cargo setpoint build)
cargo setpoint verify "$artifact"
cargo setpoint test "$artifact" --input tests/input.txt --expected tests/expected.txt
cargo setpoint run "$artifact" --input tests/input.txt
```

`new` generates Cargo.lock. Commit it. Builds use `--locked`; update dependencies
explicitly with Cargo. Artifacts are immutable content-addressed directories under
`target/setpoint` (or `--out-dir`). A failed build does not replace earlier output.
A manifest records the module name, version, component size, and SHA-256; it is not
a signature or a registry installation. Review Rust sources and dependencies
before building: Cargo build scripts run as ordinary native code.
