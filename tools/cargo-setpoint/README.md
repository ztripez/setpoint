# Setpoint module toolchain

`cargo-setpoint` scaffolds, builds, verifies, runs, and tests independent Rust WASM
modules for Setpoint consumers. The supported interface is the current pure
`transform` world: input bytes → output bytes or a guest diagnostic. The consumer
owns the byte format and validation. The module cannot import host services.

The tool and its bundle format live above Setpoint's kernel. There is no registry,
OCI transport, installation controller, or arbitrary controller-loading API.

## Install

From the Setpoint repository:

```sh
cargo install --locked --path tools/cargo-setpoint
rustup target add wasm32-unknown-unknown
cargo setpoint doctor
```

For development without installation, use
`cargo run --locked -p cargo-setpoint -- <command>` from the repository instead.
The tool requires Rust 1.93 or later. `doctor` checks the active Cargo/Rust versions
and the installed guest target without changing the toolchain.

## Create and exercise a module

```sh
cargo setpoint new ./my-module
cd my-module
cargo test --locked
artifact=$(cargo setpoint build)
cargo setpoint verify "$artifact"
cargo setpoint test "$artifact" --input tests/input.txt --expected tests/expected.txt
cargo setpoint run "$artifact" --input tests/input.txt
```

`new` writes a standalone Cargo project, the canonical WIT interface, a Rust
implementation, native unit tests, byte fixtures, a README, a stable Rust toolchain
file, and Cargo.lock. It refuses existing destinations, including empty directories.
Use `--name my-module` when the directory name is unsuitable as a Rust package name.
Use `--offline` to generate the initial lockfile from cached dependencies.

The starter echoes nonempty input. Replace its `transform` function with your
policy, specify the input/output contract in your consumer, and update both native
and component fixtures. The WIT copy belongs to that module's chosen interface
version; future tool upgrades do not silently rewrite it.

If initial lockfile generation fails, `new` exits unsuccessfully and leaves the
created sources for inspection. Resolve Cargo's error and run `cargo generate-lockfile`
in that directory. Builds always use `--locked`; dependency updates are explicit.

## Build options

```sh
cargo setpoint build \
  --manifest-path path/to/Cargo.toml \
  --package my-module \
  --features alternate \
  --no-default-features \
  --profile release \
  --target-dir /tmp/module-build-cache \
  --out-dir ./dist \
  --offline
```

`--package` selects a workspace member; omit it when the manifest names the module.
Virtual workspaces require an explicit package. The selected package must contain a
`cdylib` target. Feature flags include comma-separated/repeated `--features`,
`--no-default-features`, and `--all-features`. `--profile` accepts Cargo profiles and
defaults to `release`. Relative CLI paths are resolved from the invoking directory.

The tool runs Cargo for `wasm32-unknown-unknown`, reads the selected artifact from
Cargo's JSON messages, and encodes its embedded WIT metadata into a component. It
supports custom library names and Cargo output locations; it never guesses the
`.wasm` filename or reuses a previous artifact after a failed build.

Guest builds default to `<Cargo target directory>/setpoint-build`, keeping their
Cargo lock separate from the host tool's build. `CARGO_TARGET_DIR` and Cargo
configuration participate in Cargo's target-directory resolution. `--target-dir`
overrides the guest cache. Bundles default to `<Cargo target directory>/setpoint`;
`--out-dir` overrides their parent directory.

On success stdout contains exactly one absolute bundle path. Progress and compiler
diagnostics go to stderr, making `artifact=$(cargo setpoint build)` usable in CI.

Cargo executes native build scripts and procedural macros as usual. The WASM
execution restrictions apply to the resulting component, not the Rust build.
A lockfile pins resolved dependencies; it does not pin compiler versions or guarantee
byte-identical builds across different machines/toolchains.

## Bundles

A bundle is a directory containing `module.wasm` and `module.json`:

```json
{
  "format_version": 1,
  "name": "my-module",
  "version": "0.1.0",
  "component": {
    "file": "module.wasm",
    "size": 12345,
    "sha256": "<64 lowercase hexadecimal characters>"
  }
}
```

This is an illustrative descriptor; builds derive size and SHA-256 from actual
component bytes. Name and version come from Cargo metadata. The output directory
name is SHA-256 of the exact emitted descriptor bytes, so package identity and
component content both contribute to the address. It is distinct from a Setpoint
resource UUID, resource revision, or generation.

Builds validate in a temporary sibling directory before renaming the complete
bundle into place. Identical rebuilds verify and reuse existing content; they never
overwrite a damaged artifact. Failed compilation, encoding, or validation leaves
previous bundles intact. An interrupted staging directory is never a published
bundle. Publication is atomic within the output filesystem; this is not a
power-loss durability guarantee.

`verify` checks the versioned descriptor, component filename, size, SHA-256,
required export signature, unavailable imports, and bounded instantiation. Unknown
manifest fields and format versions are errors. Instantiation may execute start
functions under host limits; verification does not call the exported `run` function.
A component that rejects a particular input can therefore still pass verification.
Use `test` for behavior.

Bundles can be copied to another directory and verified there. Their descriptors
are unsigned; a valid digest proves content consistency, not publisher identity.
Consumers can load `module.wasm` with the recorded SHA-256 through `setpoint-wasm`.
No Cargo build is needed on the machine executing a prebuilt bundle.

## Run and test

```sh
cargo setpoint run "$artifact" --input request.bin --output response.bin
printf 'hello' | cargo setpoint run "$artifact"
cargo setpoint test "$artifact" --input request.bin --expected response.bin
```

`run` writes raw bytes to stdout unless `--output` is supplied. File output is
replaced atomically only after successful execution. `test` compares exact bytes
and exits unsuccessfully on mismatch or execution failure. Both commands verify the
bundle and recheck the component digest when executing it.

They use the same [host limits](../../consumers/wasm-labels/README.md#execution-limits)
as the application: no imports, 64 KiB payloads, bounded memory and fuel. Neither
command persists resources or chooses a consumer's JSON schema.

## Repository integration and checks

`scripts/build-wasm-components.sh` builds the media policies through this tool and
copies their component bytes to the demo filenames used by the consumer tests.
The previous standalone component-encoding example has been replaced by this path.

```sh
scripts/build-wasm-components.sh
cargo test --locked -p cargo-setpoint -p setpoint-wasm -p setpoint-wasm-labels
```

Toolchain tests scaffold outside this workspace, check generated formatting/lints
and native tests, build a custom-named library, select a feature variant, execute
fixtures, detect corruption, reject unsafe manifest paths, and prove failed builds
do not publish stale output. CI also runs the complete workspace checks.


## Serve modules

The optional [REST/SSE daemon](../../daemon/README.md) accepts these bundles through
`--module alias=/absolute/bundle/path`. The CLI and daemon share the canonical
`setpoint-module` descriptor and verifier. The daemon admits digest-pinned desired
invocations and persists their observations; the build tool remains independent of
resource lifecycle and HTTP.

## Packages with settings

A package can declare `[package.metadata.setpoint.settings]` with
`format_version = 1`. The builder copies that explicit opt-in to the bundle
manifest; existing packages without it keep the byte transformation contract.
The component then implements the [versioned settings protocol](../../extensions/module-protocol/README.md)
over the unchanged transformation ABI. Verification requests its description,
checks the schema and presentation, and validates the provided initial fields.
Required fields may be supplied later by the operator; complete structural and
semantic admission happens when saving the configured instance.

The [configurable text example](../../consumers/configurable-text/README.md) derives
its schema from its Rust settings type and supplies labels and task groups. Its
installed description is exposed by `setpoint-daemon` to an unchanged frontend.
`run` and `test` still send exactly the supplied bytes: for a settings-aware
package, those bytes must contain a protocol request rather than plain text.
