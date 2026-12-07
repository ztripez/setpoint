# Cargo release process

Setpoint publishes a collection of Rust 2024 packages to crates.io under
`MIT OR Apache-2.0`. Use a clean commit, Rust 1.93 or later, and a Cargo
target directory with available space outside the source checkout. Installation
examples in the package READMEs use the published crates.

## Release order

Within each group, select crates whose release versions are absent from crates.io.
Cargo publishes dependencies before the crates that use them. Use `--dry-run`
from the workspace root to verify the selected packages from extracted archives
before an upload.

An uploaded version remains reserved after a yank. Increment that crate's
version and update the workspace lockfile before preparing another archive.

```sh
cargo publish --locked --all-features -p setpoint -p setpoint-inputs -p setpoint-server
cargo publish --locked --all-features -p setpoint-wasm -p setpoint-module -p cargo-setpoint -p setpoint-daemon
cargo publish --locked --all-features -p setpoint-filesystem -p setpoint-content \
  -p setpoint-publication -p setpoint-selection -p setpoint-snapshot -p setpoint-git
```

Record user-visible changes in the [changelog](../CHANGELOG.md). Check each
archive with `cargo package --list -p <package>`. The archives should include
their license terms and README, the kernel's PostgreSQL schema, the WASM host's
WIT file, and the CLI's scaffold templates where applicable. Keep the media
examples and reference guests in the workspace.

## Consumer verification

Run the [kernel quickstart](../README.md#quickstart) in a standalone
Cargo project. Exercise the storage backends separately. Test the default REST
operation and repeat with the `mcp` feature enabled to verify the shared result.
Use a disposable PostgreSQL database for the PostgreSQL check and migration.

Install the daemon and tooling with `cargo install --locked` in a scratch
installation root. Follow the [daemon walkthrough](../daemon/README.md#run-an-echo-module)
from scaffold to a successful invocation. Verify the docs.rs builds after the
registry has indexed each uploaded version.
