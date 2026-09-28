# ARR consumer project

ARR is a separate project developing thin media interoperability contracts,
replaceable controllers, and a reference application using Setpoint's public
API. Its local Git repository lives beside this one at `../arr`, with its own
Cargo manifest, lockfile, and history. It is not a Setpoint workspace member.

The project depends on the local framework checkout:

```toml
[dependencies]
setpoint = { path = "../setpoint", features = ["sqlite", "schema"] }
```

The ARR repository owns its [development setup](../../arr/README.md),
[architecture and milestones](../../arr/docs/architecture.md), and
[original design draft](../../arr/docs/design-draft.md). These links require the
sibling checkout. ARR's first slice registers existing local files, inspects them
with ffprobe, and reconciles user-selected artifacts against episode intent.
Its [second slice](../../arr/docs/second-slice.md) adds managed importing with
persisted copy checkpoints and finalizer cleanup. Shared contracts, domain
policy, adapters, and application composition have explicit module ownership.
Its [music slice](../../arr/docs/third-slice.md) adds recording identities, release
editions, and track intent. Television and music share the existing storage and
inspection controllers, with domain policy in their own reconcilers. All three
slices use Setpoint's public API without kernel changes. Acquisition and inspection
replacement follow below; compound locations remain planned.

Its [module/CLI slice](../../arr/docs/fourth-slice.md) adds native module registration
and generic resource discovery, schemas, and revision-checked intent operations.
ARR owns the registry, admission, composition, and CLI. Its concrete framework
need is the optional `schema` feature on Setpoint's canonical `ResourceRef`, so
ARR can derive spec schemas without copying that type. A non-media schema test
in this repository covers that feature; runtime and persistence behavior are unchanged.

The [HTTP acquisition slice](../../arr/docs/fifth-slice.md) adds verified streaming
downloads behind the same television/music artifact contract. It reproduced a
generic retry failure: a controller's own progress writes could override backoff.
Setpoint now acknowledges those status revisions when scheduling the next pass,
while external and related changes still wake it. The reproduced failure and
domain-independent coverage are recorded in [reliability evidence](reliability.md).

The [inspection replacement slice](../../arr/docs/sixth-slice.md) runs ffprobe and
MediaInfo across adopted files, managed imports, and HTTP downloads with unchanged
television/music controllers. ARR owns the inspection interface, observations,
provider configuration, and cache invalidation. Replacement reuses completed output;
process recovery resumes inspection without another download. This slice required
no Setpoint API, runtime, or persistence changes.

The [durable activity slice](../../arr/docs/tenth-slice.md) records controller
condition changes in Setpoint events and exposes them through ARR's generic API,
CLI, and console. Separate status and event writes leave an interruption gap;
`Mutation::StatusWithEvent` supplies the minimal generic atomic operation. Memory
and SQLite regressions verify rejected mutations leave both status and history
unchanged; the runtime retains its own-write scheduling behavior. Event policy,
severity, messages, filters, and presentation remain in ARR.

## Framework feedback

ARR should deliver useful application features and use their acceptance cases to
identify concrete Setpoint gaps. A framework change needs a domain-independent
regression case here and the corresponding application case in ARR. Media types,
provider selection, path mapping, and application workflows remain ARR concerns.

The existing [`setpoint-media` consumer](../consumers/media/README.md) stays a
small reference application in this workspace. Its local import and ffprobe
implementation provide experience for ARR's adapters; its path-based
`MediaItem` does not define ARR's artifact or entity contracts.

Local path dependencies use the working checkout, including uncommitted edits.
ARR's lockfile does not pin Setpoint source, so shared results should identify
both repository revisions. This setup introduces no submodule or copied kernel.
