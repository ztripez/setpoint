# setpoint-wasm

Run a digest-pinned WebAssembly component that implements Setpoint's [transform
interface](wit/transform.wit). Each invocation supplies and receives bytes. The
host links no guest imports and bounds component size, memory, payload size,
concurrency, and execution fuel.

Add the library with `cargo add setpoint-wasm`. Create a [host](https://docs.rs/setpoint-wasm/latest/setpoint_wasm/struct.Host.html),
validate the component and its expected digest, then call `Host::run` with the
same digest and a payload. Validate the returned bytes against your application's
contract before recording an observation.

Use [cargo-setpoint](https://crates.io/crates/cargo-setpoint) to scaffold, build,
and verify components. See the [Rust API reference](https://docs.rs/setpoint-wasm).
