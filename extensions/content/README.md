# Setpoint content controllers

Add the library with `cargo add setpoint-content`. See the [Rust API reference](https://docs.rs/setpoint-content).

Optional artifact availability and acquisition lifecycle controllers. The package
uses Setpoint stores, watches and reconciliation without depending on ARR, an HTTP
server, a registry, media inspection or a downloader implementation.

Applications provide `LocationReader` implementations for availability and
`AcquisitionAdapter` implementations for materialization and cleanup. Providers
own their work resources. The acquisition controller records the provider's
finalizer before work, releases previous ownership before changing providers, and
keeps unresolved cleanup visible when a provider is unavailable. Published
artifacts have independent lifetimes; readiness does not establish domain
suitability or authorize replacement/deletion.

ARR uses this implementation through its existing registration modules. Its
persisted `arr/Artifact.v1alpha1` and `arr/Acquisition.v1alpha1` kinds are retained
intentionally: moving Rust code must not create new resource collections in an
existing database. There is one canonical contract, re-exported by ARR. A future
namespace migration would need its own explicit storage migration.

The controllers accept a stable history source with `with_event_source`; ARR
supplies its original source names. `status` exposes the shared Ready-condition
checkpoint writer so ARR and these controllers use identical atomic status/event
semantics rather than maintaining copied implementations. It is a helper, not a
second reconciler or event store.

## Plain-text example

From the Setpoint workspace:

```sh
cargo run -p setpoint-content --example plain_text
cargo test -p setpoint-content --all-targets
```

The example uses a temporary SQLite database and a text provider, with no media
or network dependencies. It steps reconciliation explicitly to verify finalizer
ordering, deliberately creates output before the request's Ready checkpoint,
reopens SQLite, and confirms recovery reuses a single copy and artifact. Deleting
the source and acquisition request leaves the artifact available. Temporary state
is removed on completion. It demonstrates the provider interface, not a production
filesystem copy service or distributed exactly-once execution.

Generic acquisition tests also cover provider switching, held/failed cleanup,
missing providers, reopening, duplicate registration and stable event emission.
ARR retains tests of its actual local, HTTP, SAB and Deluge implementations.

The package assumes Setpoint's single logical runtime per controller/store. It
adds no distributed lease, cross-store transaction or implicit cleanup policy.
