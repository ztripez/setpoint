# ARR consumer project

ARR is a separate media orchestration project using Setpoint's public API. Its
local Git repository lives beside this one at `../arr`, with its own Cargo
manifest, lockfile, and history. It is not a Setpoint workspace member.

The scaffold depends on the local framework checkout:

```toml
[dependencies]
setpoint = { path = "../setpoint", features = ["sqlite"] }
```

The ARR repository owns its [development setup](../../arr/README.md),
[architecture and milestones](../../arr/docs/architecture.md), and
[original design draft](../../arr/docs/design-draft.md). These links require the
sibling checkout. ARR's first slice registers existing local files, inspects them
with ffprobe, and reconciles user-selected artifacts against episode intent.
Managed importing and the broader media architecture remain planned.

## Framework feedback

ARR should deliver useful application features and use their acceptance cases to
identify concrete Setpoint gaps. A framework change needs a domain-independent
regression case here and the corresponding application case in ARR. Media types,
provider selection, path mapping, and application workflows remain ARR concerns.

The existing [`setpoint-media` consumer](../consumers/media/README.md) stays a
small reference application in this workspace. Its local import and ffprobe
implementation provide experience for ARR's future adapters; its path-based
`MediaItem` does not define ARR's artifact or entity contracts.

Local path dependencies use the working checkout, including uncommitted edits.
ARR's lockfile does not pin Setpoint source, so shared results should identify
both repository revisions. This setup introduces no submodule or copied kernel.
