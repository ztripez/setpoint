# A configurable WASM package

This pure text formatter demonstrates settings supplied by an installed package,
without a frontend component or a media-specific resource type. Its Rust `Settings`
type generates the canonical JSON Schema. The component also owns field labels,
task groups, initial values, and semantic validation: a whitespace-only prefix is
rejected even though it satisfies the structural string schema.

The package opts in through Cargo metadata:

```toml
[package.metadata.setpoint.settings]
format_version = 1
```

Build with `cargo setpoint build --manifest-path
consumers/configurable-text/guest/Cargo.toml`. The resulting content-addressed bundle
contains `module.json` and `module.wasm`. The build verifies the component's pure
transformation ABI and requests its settings description. It checks the schema,
field presentation and provided template fields; complete desired settings are
validated structurally and semantically when the operator saves an instance.
Use the project's guarded Cargo wrapper and configured target directory when
building inside this development workspace.

Start `setpoint-daemon --database /path/to/isolated.sqlite --module
formatter=/path/to/bundle --ui /path/to/existing/ui/dist`. `GET /api/v1/settings`
now discovers the module's settings, with fields under `/values`. No frontend
rebuild or module-name-specific UI branch is involved. Loading the same component
under another alias is a separate installed contribution; creating multiple
settings resources for one alias gives independently named configured instances.

Create a `setpoint/ModuleSettings.v1alpha1` resource using the discovered definition's
`template` as its complete spec. Its `module` and `sha256` bind settings to the exact
installed component, while `values` contains the module's own fields. Creation and
updates use normal resource CRUD, including `expected_revision` on replacement.
The host validates the canonical schema, then the component validates semantics
before the write. Neither step executes an invocation or acquires external data.

An invocation references the saved settings instance explicitly:

```json
{
  "module": "formatter",
  "sha256": "copy the installed component digest",
  "settings": {
    "kind": "setpoint/ModuleSettings.v1alpha1",
    "uid": "copy the created settings resource UUID"
  },
  "input": [104, 105]
}
```

With the initial settings, the result bytes spell `Note: hi`. Saving a prefix of
`Hey: ` and enabling capital letters makes the same invocation reconcile to
`Hey: HI`. Its ready status records the settings reference and revision used.
Settings edits wake dependent invocations. The controller rereads the source
before committing and discards detected superseded successes or failures. There
is no atomic cross-resource compare-and-write: readers must compare the recorded
settings revision with the current source before treating output as current. Settings and results survive daemon restart in SQLite.
Replacing an alias with a different component cannot silently reinterpret old
settings or leave an old ready result accepted: its digest pin becomes blocked.

The settings resource records admitted desired configuration. Application is
observed on each invocation, not falsely reported as applied to an idle global
module. There is no implicit global/domain/entity merge, secret storage, arbitrary
controller registration, or host-effects ABI in this example. Those are separate
capabilities; the component remains bounded, pure, and import-free.

`cargo-setpoint`'s `configurable_settings` integration test builds this actual guest,
starts real TCP/SQLite hosting, checks schema and semantic rejection, edits an
instance, waits for dependent output, tests revision conflicts, restarts the daemon,
and replaces the installed digest. Existing toolchain and daemon tests retain
coverage for ordinary byte-transform packages without settings.

Build with `--features operator-prefix` to omit the required prefix from the
initial template. Installation and discovery still succeed: the renderer asks the
operator for the missing value. Incomplete creation is rejected, and a complete
operator-supplied value is admitted normally. The second real guest integration
test proves this path without inventing a default.

Partial templates are a bounded feature of the [settings contract](../../extensions/settings/README.md),
not arbitrary schema completion. Schemas using conditional or exclusive branches
must supply a fully valid template for those unsupported partial cases.
