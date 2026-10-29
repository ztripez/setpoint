# ARR → reusable Setpoint controllers: triage

Inspected 2026-10-29: ARR `1d6a552baf4e638d545e491cd4822cc5a8bd63ea`,
Setpoint `98727bbf08f087d70065964beac907d306f84b47`.
ARR checkout: `/mnt/work/arr-series-ui/arr`; Setpoint checkout:
`/mnt/code/projects/setpoint`. References prefixed `ARR:` are relative to the
ARR checkout; `Setpoint:` references are relative to Setpoint. This is source
triage, not an implemented extraction or a new runtime acceptance result.

## First slice implemented

The artifact/acquisition extraction is implemented in Setpoint commit `68a5b4b`
and consumed by ARR commit `25215f78`. See
[the optional content package](../extensions/content/README.md). Its six tests,
ARR's acquisition/artifact-focused tests and strict lint pass. The remaining
priorities below are triage, not implemented work. This change is local and has
not been deployed to the running ARR service.

## Recommendation

Keep Setpoint core responsible for resource lifecycle, revisioned stores,
reconciliation, watches, durable scheduling and events. Publish reusable
controllers as optional Rust packages built on that core. Keep media identity,
quality, monitoring and provider policy in ARR. Most promising code is already
conceptually generic; the work is separating its package dependencies and public
contracts, not replacing it with a universal workflow engine.

Package names below describe proposed boundaries, not an instruction to create
all these crates immediately. A small controller-support package can hold the
first reusable infrastructure; separate larger packages when dependencies justify it.

| Order | Candidate | Destination | Value / effort / principal risk |
| --- | --- | --- | --- |
| 1 | Artifact availability and acquisition lifecycle | Optional content-controller package | High / medium / preserve cleanup ownership and independent outputs |
| 2 | Revision-tracked dependency reads and shared registry seam | Controller support; assess minimal core API separately | High / medium / observations are not an atomic multi-resource transaction |
| 3 | Candidate eligibility and independent ranking | Optional selection-controller package | High / medium / preference must never become acquisition authority |
| 4 | Refreshable external snapshots | Optional polling-controller support | Medium / medium / distinguish provider cooldown from runtime error backoff |
| 5 | Owned filesystem outputs and publication mechanics | Optional filesystem package, in stages | High / high / media inspection dependencies and filesystem race assumptions |
| 6 | Durable event-to-delivery handoff | Optional delivery package; defer implementation | Medium / medium-high / remote delivery cannot promise exactly once |

No wholesale movement into Setpoint core is justified by this review.

## 1. Artifact and acquisition controllers — first extraction

**Existing consumers:** local acquisition (`ARR:src/adapters/local_acquisition/mod.rs:49`),
HTTP (`ARR:src/adapters/http/acquisition/provider.rs:23`), SAB
(`ARR:src/adapters/downloaders/acquisition/provider.rs:22`) and Deluge
(`ARR:src/adapters/downloaders/torrents/provider.rs:29`) implement the same
`AcquisitionAdapter`. Local, managed-import and HTTP locations implement
`LocationReader` in `local_artifact.rs:16`, `managed/reader.rs:17` and
`http/reader.rs:16`. This is existing reuse, not a hypothetical second consumer.

**Extract:** `Artifact`, availability status, `Acquisition`, request status,
`ArtifactController`, `AcquisitionController`, `LocationReader`,
`AcquisitionAdapter` and `Release`. See `ARR:src/contracts.rs:10`, `:45`,
`src/controllers/artifact.rs:22` and `src/controllers/acquisition.rs:30`.
These controllers already dispatch by registered kinds and preserve a single
writer for shared status. Keep ARR `Module` registration and private configuration
in ARR initially; inject stores, readers, adapters and watches directly.

Conceptual interface, retaining the existing shape:

```rust
ArtifactController::new(location_readers)?;
AcquisitionController::new(source_adapters)?;
// Adapters: acquire(request) -> (status, action); release(request) -> Release.
```

**Keep outside:** torrent seeding, SAB history cleanup, protocol credentials,
TV episode satisfaction and media inspection. A ready artifact means a
representation is available, not that it satisfies an episode or license policy.

**Benefit:** HTTP/local/native materialization can serve documents, software
packages or datasets without importing television. **Risk:** deleting a request
must not delete independently published artifacts; changing provider must finish
old finalizers even when the old source is gone. Preserve both behaviors.

**First acceptance:** consume the extracted controllers from ARR unchanged;
exercise existing local and HTTP adapters plus a tiny non-media example using
plain text. Cover restart, provider changes, missing provider, finalizer retention
and independent-artifact survival. The example validates the interface; it is not
the evidence that originally justified extracting it.

## 2. Dependency observations — support API, not another controller

`ARR:src/registry/inputs.rs:10` implements tracked reads, missing-resource
observations, collection membership, transient gates and frozen input revisions.
Existing users include ranking (`src/controllers/ranking.rs:301`), trash
(`src/adapters/library/trash/recycle.rs:138`) and list cleanup
(`src/adapters/import_lists/cleanup/controller.rs:25`).

**Extract:** the observation set and revision-validation mechanics. Do not expose
ARR's state directory through a generic observation object. A minimal host-owned
resolver should supply metadata and collection membership from the same stores
used by controllers. Typed read access should retain the existing canonical
resource types.

```rust
// Conceptual boundary, not a new parallel Resource model:
let mut inputs = Inputs::new(resolver);
let selected = inputs.read::<S>(&reference).await?;
let still_current = inputs.current().await?;
let frozen_versions = inputs.versions();
```

Inspect the registry overlap first: `ARR:src/registry.rs:184` owns SQLite creation,
state directory and startup time; `Setpoint:server/src/registry.rs:176` registers
caller-owned stores with admission/schema discovery. Share the store-access seam
rather than move ARR's directory/SQLite assumptions into core or create a third
registry. HTTP-serving types should not become a dependency of headless controllers.

**Benefit:** one implementation of stale-read, absent-input and membership checks.
**Risk:** `current()` checks revisions sequentially. It does not lock resources,
provide an atomic snapshot, or fence an external side effect against subsequent
edits. Keep immediate revalidation and operation-specific ownership checks.
Do not advertise serializable transactions or distributed locks.

**Acceptance:** retained versus transient observations, insertion into an empty
collection, deletion, changed revision, inconsistent repeat reads and reopening.
Verify the resolver returns the exact registered store, not a second database.

## 3. Independent ranking — reusable controller package

`ARR:src/controllers/ranking.rs:17` separates `EligibilityPolicy` from `Ranker`
(`:69`). Weighted and lexicographic implementations already exist in
`src/rankers/weighted.rs:55` and `src/rankers/lexicographic.rs:66`; TV quality
ranking is a separate domain implementation. Contracts are in
`src/contracts/ranking.rs`.

**Extract:** candidate evidence, eligibility outcomes, ordered recommendations,
explicit ties/secondary ranking, frozen dependency versions, and the ranking
controller. Reuse the current traits rather than introduce a second scoring DSL.

```rust
EligibilityPolicy::assess(/* intent, candidate, tracked inputs */);
Ranker::rank_groups(/* profile, intent, candidates, tracked inputs */);
// Result: explained recommendation and dependency revisions; no transfer.
```

**Keep outside:** episode matching, release-title parsing, quality/cutoff groups,
language suitability and upgrade permission. Numeric measurement names and weights
remain authored data. The current candidate points to acquisition sources/artifacts;
start as content selection rather than claiming it fits every optimization problem.
There is also a concrete coupling to remove: `EligibilityPolicy::selection_context`
and `authorize_choice` accept `selectors::explicit::Choice`. Separate ranking
preflight from selection/action authorization, or extract that existing canonical
choice contract deliberately. Do not copy it into a second ranking-only model.

**Benefit:** interchangeable ranking for other content domains. **Risk:** an
eligible recommendation is preflight evidence, never authorization to download,
replace or delete. Domain controllers must revalidate at those boundaries.
**Acceptance:** hard rejection overrides any score, unknown inputs cannot win,
profile/dependency changes invalidate results, ties are real ties, and ranking
alone creates no acquisition. Keep existing exclusion/tie tests.

## 4. Refreshable snapshots — extract repeated state transitions

TVDB and TVmaze search/catalog reconcilers are closely parallel:
`ARR:src/adapters/tvdb/controller.rs:13,64` and
`src/adapters/tvmaze/controller.rs:13,64`. They already share deadline arithmetic
in `src/adapters/metadata_refresh.rs`. Both preserve previous data on fetch failure,
track intent generation and persist next retry/refresh evidence.

**Extract:** a small snapshot reconciliation helper with typed payload and provider
fetch callback: evaluate due work, fetch, retain last-good payload, record success
or classified failure, and derive Setpoint `Action` from a durable deadline.

```rust
// Sketch: adapter owns spec validation, fetch, classification and status mapping.
refresh(previous, intent_generation, now, policy, fetch).await
```

**Keep outside:** TVDB/TVmaze schemas and identity mapping, authentication,
pagination, provider-specific rate limits and the current 900–604800-second bounds.
Those bounds are metadata product policy, not universal scheduling defaults.
Setpoint already has persistent scheduling and `Backoff`
(`Setpoint:src/runtime/mod.rs:19,31`); do not create another timer engine.

**Benefit:** consistent recovery and last-good handling for other catalogs/APIs.
**Risk:** forcing all providers into one failure policy; manual refresh must not
silently override an authoritative provider cooldown. **Acceptance:** both current
adapters retain their behavior under restart, stale generation and provider errors.

## 5. Filesystem mechanisms — split before exporting

Start with existing shared `OwnedFiles` (`ARR:src/adapters/owned_files.rs`), used
by managed import (`managed/files.rs:27`), HTTP (`http/controller.rs:40`) and
metadata artwork (`library/television/metadata/artwork.rs:70`). It owns staging,
resource-scoped outputs and exact cleanup. This utility is not itself a controller.
It assumes an application-controlled directory and explicitly does not defeat
hostile filesystem races; retain that boundary.

A subsequent reusable publication controller can accept verified bytes/path
identity, explicit destination/replacement authority and injected guards. Current
`Publication::Guard` (`library/publication/mod.rs:42`) already separates application
checks. However `publication/readers.rs:38` requires `FileLocation: MediaLocation`
and `:117` requires media inspection. That coupling must be removed from the
mechanical writer, while ARR supplies equivalent authorization at its boundary.

```rust
// Target boundary, not permission inferred from a path:
publish(verified_source, destination, replacement_receipt, guards)
```

Library publication and generated metadata writes are two concrete clients of
recoverable staging/owned replacement. They do not necessarily need one identical
replacement algorithm. Retain filesystem capability distinctions and existing NFS
behavior. Do not merge their entire state machines merely because both write files.

Durable reservations (`library/reservations.rs:15`) are another supporting seam:
attribute operations acquire them (`television/attributes/operation/scope.rs:39`),
and the television trash guard checks them (`television/trash_guard.rs:38`)
through tracked collections. Frozen scopes survive edits and
deletion until the original owner releases them. Keep paths/filesystem matching in
the filesystem package; do not relabel these cooperative holds as expiring leases
or atomic cross-resource exclusion.

**Keep outside:** episode-to-path naming, series ownership, monitoring, companion
selection, inspected media suitability and user deletion/retention policy.
**Benefit:** reusable installers, model stores and dataset publication.
**Risk/acceptance:** highest-risk extraction here. Preserve lost-checkpoint replay,
byte/identity checks, changed-target refusal, finalizers, NFS replacement,
cross-filesystem behavior and explicit cleanup authority. Never relax a guard to
make a non-media example pass.

## 6. Durable delivery — valid candidate, parked

`ARR:src/adapters/webhooks/controller.rs:18` already handles frozen message
identity, attempt checkpoints, uncertain acknowledgement and bounded retry.
`webhooks/handoff.rs:91` supplies journal-derived delivery handoffs, used by both
health (`health/controller.rs:74`) and update (`updates/controller.rs:74`)
subscriptions. Television subscriptions are a further consumer.

**Extract later:** event-to-delivery receipt mechanics and a transport-neutral
attempt controller; inject authorization and transport preparation/sending.

```rust
// Transport prepares a pinned target; the controller checkpoints before sending.
prepare(message) -> prepared_target;
send(prepared_target, message) -> confirmed_or_uncertain_outcome;
```

**Keep outside:** TV event selection/rendering, health/update milestone meaning,
recipient discovery and provider-specific transport configuration.
Use Setpoint's existing events/status-with-event mutation; no second event store.
**Benefit:** reusable outbound jobs. **Risk:** stable keys are not remote exactly-once
execution; preserve endpoint pinning and lost-acknowledgement semantics.
**Acceptance:** health and update consumers retain deduplication, pause/restart,
endpoint-change refusal and uncertain-send handling. Notifications remain deferred
by the user; this triage does not restart that implementation work.

## Keep in ARR and reject for now

- Television catalog shape, episode/season identities, monitoring, special/anime
  numbering, quality/upgrades, release naming and Wanted state.
- Torrent/Usenet policy: seeding and ratio obligations, retention, unpack/repair
  completion, native queue semantics and indexer taxonomy. Protocol adapters can
  eventually be separate packages; none of those rules belong in core.
- UI navigation and provider authentication settings. The registry may advertise
  schemas; it must not hardcode episode/artist screens.
- A generic DAG/saga engine spanning search → download → inspect → publish. Existing
  controllers have materially different ownership and cancellation semantics;
  this review supplies no evidence that a common workflow language simplifies them.
- Moving all health/update/deployment code into core. Systemd, release layout and
  private configuration are deployment choices, not resource-model primitives.
- Promoting every shared helper into a controller. Bounded process execution is
  already shared by inspection; it can be a utility if needed, not an automatic
  arbitrary-command resource in the framework.

## Extraction sequence and migration gates

1. Extract artifact/acquisition implementation without changing stored contracts;
   ARR composes it through existing adapters. Demonstrate plain-text materialization.
2. Resolve the existing registry overlap and extract tracked observations. Then
   extract ranking with existing weighted/lexicographic policies and ARR eligibility.
3. Extract the snapshot helper using TVDB and TVmaze as real clients. Review whether
   the reduction actually warrants a public package API before expanding it.
4. Split byte-level filesystem evidence from media inspection; migrate one writer
   at a time. Delivery remains parked.

For every step, there must be one canonical type/controller implementation. Do not
leave copied ARR and Setpoint engines behind. Preserve existing persisted `arr/*`
kind strings, finalizer identifiers, event identities and receipt semantics during
code movement; namespace branding is not a reason to migrate production state.
If a new persisted contract is necessary, design and test that migration separately
against the existing database, not by registering a parallel empty resource kind.

Avoid bundling an ARR `Registry`, SQLite factory, TV types or HTTP server into the
new controller package. Keep a single authoritative store, inject capabilities,
and exercise the extracted package directly from ARR. Run focused contract and
recovery tests per step; use the release regression once the composed change is
ready. This triage does not authorize a production state migration or deployment.

## Second extraction implemented

The optional `setpoint-inputs` package now owns dependency observations and the
canonical `InputVersion` contract. ARR and Setpoint server implement a small read
interface over their existing registered stores; neither opens another store or
copies the tracking engine. ARR exposes only its state-directory path as read-only
host context. Generic tracking does not expose the write-capable registry.

The optional `setpoint-selection` package now owns candidate/ranking contracts,
ranking reconciliation, hard eligibility filtering and explicit tie composition.
ARR still supplies weighted, lexicographic and television policies. ARR's evidence,
selection context and choice-authorization callbacks remain application-owned.
Existing kind strings and ranking history sources are preserved.

The package is exercised with document candidates through Setpoint server's
separate registry. This establishes reuse outside ARR without introducing a
universal registry or workflow engine. Coherence checks remain read checks, not
cross-resource transactions or side-effect authorization.

Snapshot refresh is the next extraction candidate. Filesystem publication and
delivery remain separate work. These changes are local source changes, not a
production deployment.

## Third extraction implemented

The optional `setpoint-snapshot` package owns the repeated refresh lifecycle.
TVDB and TVmaze search/catalog controllers use its helper, while their payloads,
status schemas, provider clients, error classification and 60-second retry policy
remain ARR-owned. The existing metadata scheduling facade delegates deadline
arithmetic to the package and retains ARR's 900–604800-second admission bounds.

The helper preserves last-good observations on classified failures, honors
persisted cooldowns, allows new generations to request immediate recovery, and
uses the existing optimistic status/history writer. A non-media document test
uses SQLite reopen; ARR retains provider and runtime-restart regression tests.
Search resources retain their existing absence of a persisted retry-deadline
field; this extraction does not silently add stronger durability semantics.

This is a helper over typed resources, not a new timer engine or canonical
metadata resource. No provider-specific code entered the kernel. Filesystem
evidence/publication remains the next separate candidate; delivery stays parked.

## Fourth extraction implemented: filesystem mechanisms

The optional `setpoint-filesystem` package owns canonical file evidence,
resource-scoped `OwnedFiles`, bounded copy/recovery, identity/hash helpers and
non-replacing publication. ARR's library writer now delegates its copy and
new-destination commit mechanics, and managed imports, HTTP and artwork share
the extracted staging utility. The existing copy tests moved with their engine.

The generic writer accepts `FileSource` byte evidence without a media trait.
ARR's reader remains the media authorization boundary: it still requires current
inspection before producing that source. No inspection guard was removed to make
the plain-text publication test work. Existing JSON fields and resource journals
are unchanged; errors retain ARR's distinction between observation failures,
invalid transfer checkpoints and IO failures.

Replacement and NFS-sensitive commit state machines, directory recovery,
descriptor-based exact-file cleanup, attribute coordination and reservations
remain ARR-owned. This slice is deliberately a utility extraction, not a generic
publication controller or a merger of generated metadata and library writers.
A future controller extraction still needs explicit authority/receipt boundaries.
Delivery remains parked.

## Fifth extraction implemented: new-destination publication controller

`setpoint-publication` now owns the active non-replacing lifecycle: finalizer
registration, recovery before cancellation, frozen-intent checks, staging
progression, byte verification, reauthorization, non-overwriting commit, ready
observation and cleanup/finalizer release. Hosts implement explicit required
callbacks over their existing journal; no second persisted phase model is added.

ARR dispatches active new-destination work through this controller. Its existing
media inputs, directory receipts, transfer strategy, domain guards, cancellation
schema, checkpoint/history writer and independent output inspection remain the
adapter boundary. Replacement journals and historical ownership states remain
on ARR's separate path. Frozen work, not edited desired intent, selects that path.

A plain-text SQLite installer exercises the public controller without ARR.
Publication is refused when the resource revision changes during commit
authorization. This freshness check does not claim cross-resource atomicity or
filesystem fencing. Replacement extraction remains the next separate slice;
delivery is still parked.

## Sixth extraction implemented: retained replacement transaction

The optional `setpoint-publication::replacement` module now owns reviewed-byte
verification at transaction preparation, retained backup, swap preparation,
nonblocking cooperative locking, commit, committed-file recovery proof and swap
cleanup. A prepared transaction owns its lock and is required to commit.

ARR projects its unchanged journal and private names into this API. It retains
predecessor selection/review, cancellation/finalizers and ownership handoff.
Recovery now also refuses a missing or changed predecessor backup before
acknowledging a lost commit. Plain-text tests exercise the transaction without
media types. This slice extracts the transaction, not the remaining ARR
replacement reconciliation and historical ownership states. Delivery remains
parked as previously requested.
