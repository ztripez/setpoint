# Future package layer and OCI distribution

Status: architectural direction; package/distribution APIs are not implemented.
The [module toolchain](../tools/cargo-setpoint/README.md) now supplies local build
bundles with a versioned descriptor, package identity, component size, and digest.
This concrete format is independent of future installation and registry APIs.
The [WASM media-label prototype](../consumers/wasm-labels/README.md) separately
implements local, digest-pinned pure component execution. Its provisional WIT
interface does not define package installation or registry transport.

OCI artifacts are a promising candidate for future extension distribution. Evaluate `oci-client` and `oci-spec` when a concrete consumer drives the package-layer design. This direction adds no OCI dependency or extension loader to the Setpoint core/kernel.

## Boundary to preserve

| Layer | Responsibility |
| --- | --- |
| Optional distribution adapter | Retrieve/publish package bytes; handle registry references, authentication, and OCI envelopes. |
| Future package layer | Define and validate the package manifest, content identity, compatibility requirements, and local package materialization. |
| Setpoint core/kernel | Maintain resource state, reconciliation, scheduling, conditions, events, and lifecycle. |

The dependency direction is from the optional package/distribution components toward Setpoint. The kernel must remain usable without a registry, package resolver, OCI types, or a chosen extension execution model. Packaging data or executable content does not by itself define how that content is activated; execution requires a separate decision. The WASM prototype makes that decision for one pure media-label consumer while leaving package distribution independent.

The existing `ResourceSpec`, `Store`, and `Reconciler` contracts are sufficient preparation today. A future package controller can represent desired installation and observed progress in its own resources and use ordinary finalizers for cleanup. Package behavior does not require new fields in kernel metadata or new methods on the resource store.

## Constraints for the package design

- Define a versioned package manifest independently of its distribution route. Local input must be able to reach the same validation/materialization path as registry input.
- Keep package identity and immutable content digests separate from resource UUIDs, generation, and revision. Several installation resources may refer to the same package content. Registry location belongs to the distribution adapter's configuration.
- Resolve mutable references to exact content before installation, then retain the resolved identity for restart and reproducibility. Verify expected digests and sizes against the original bytes; decoding and reserializing JSON must not silently change the bytes being verified.
- Put package schema versions and required host/API capabilities in the package contract. Choose their concrete representation with the first consumer; do not reserve speculative kernel fields now.
- Treat SQLite's resource JSON as an internal persistence representation. Distribution manifests must not inherit live resource timestamps, status, or revisions merely because resources already support Serde.

The module toolchain implements the concrete local build descriptor needed today. Installation resources, dependency resolution, capability negotiation, and registry transport remain future work; they should extend this boundary only when a consumer needs them.

## Candidate evaluation

Preliminary documentation review: 2026-09-27. The linked versions are research references, not selected dependencies. Refresh the evaluation when implementation begins.

| Candidate | Potential role | Points to verify with a real package |
| --- | --- | --- |
| [`oci-spec` 0.10.0](https://docs.rs/oci-spec/0.10.0/oci_spec/) | Typed OCI manifest, descriptor, and index representation within the adapter. | Required artifact fields and media types; preserve the Setpoint package manifest as its own domain contract. |
| [`oci-client` 0.18.0](https://docs.rs/oci-client/0.18.0/oci_client/client/struct.Client.html) | Async registry transport for manifests and blobs, including authentication and streaming. | Custom media types, digest-pinned retrieval, upload/download round trips, cancellation, and required registry interoperability. |

`oci-client` exposes both parsed and raw manifest operations. Its image-specific helpers can select a platform manifest from an index, so package selection must be explicit. Its partial-download API also documents that a partial response does not verify the complete blob digest. Evaluate a byte-preserving transport boundary and complete-content verification before relying on those paths. Keep any conversion between client manifest types and `oci-spec` types inside the adapter. [Client API](https://docs.rs/oci-client/0.18.0/oci_client/client/struct.Client.html)

OCI permits non-container content to use its image manifest. This supports investigating artifact distribution without making container execution part of Setpoint. [OCI artifact guidance](https://github.com/opencontainers/image-spec/blob/v1.1.1/artifacts-guidance.md)

The first package-layer prototype should demonstrate that one versioned package produces the same validated content from local input and an OCI round trip, that a moved tag does not alter a pinned installation, that invalid or incompatible content is rejected, and that interrupted materialization resumes from resource state. Select libraries and expose package APIs after those cases establish the required contract.
