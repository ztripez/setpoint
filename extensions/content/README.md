# setpoint-content

Reconcile whether a recorded artifact is available and drive the provider-owned
work that acquires it. Applications choose providers and decide when an available
artifact is suitable to use.

## Install

Use Rust 1.93 or later.

```sh
cargo add setpoint-content
```

## Use

- Implement `LocationReader` to inspect artifact locations. Register
  `ArtifactController` against a store of `Artifact` resources.
- Implement `AcquisitionAdapter` to acquire content through a provider and to
  release the provider's work. Register `AcquisitionController` against a store
  of `Acquisition` resources. Use `with_event_source` to assign a stable history
  source when composing either controller.

Use the resource types' `ResourceSpec::KIND` constants when registering or
querying them. Those values identify stored collections and must remain stable
for existing databases.

## Work and cleanup

The acquisition controller records a finalizer before starting provider work and
releases previous ownership before switching providers. If cleanup cannot
complete, the finalizer and error remain visible. Artifacts have a lifetime
independent of their acquisition request. Readiness reports availability. The
application still authorizes use, replacement, or deletion.

The controllers use one logical Setpoint runtime per store and controller. The
`status` module lets applications use the same revision-checked status and
event checkpointing.

For a runnable provider example, use the plain-text demonstration from a
[Setpoint source checkout](https://github.com/ztripez/setpoint/tree/main/extensions/content/examples).
Run `cargo run -p setpoint-content --example plain_text` from the workspace
root. It uses a temporary SQLite database and demonstrates recovery between
content creation and the Ready checkpoint.

See the [Rust API reference](https://docs.rs/setpoint-content).
