# Setpoint architecture

- Run `locus` for component responsibilities and `locus context <component> --brief` to locate source.
- Register a scoped change with `locus work` and request its context with `locus context --work` before editing the mapped source. Keep [the map](architecture.locus) and its source annotations aligned with changes. Close with `locus check --complete <id> --feedback <project-relative TOML>`.
- Follow the setup below on a fresh checkout. Keep generated Locus state outside `/mnt/code`.

## Architecture map

Run `locus` from the workspace root for the [architecture map](architecture.locus).
`locus context setpoint.runtime --brief` shows the runtime's responsibilities and constraints.
`locus check` checks source attribution, declared relationships, and the kernel
boundary. The scope covers the maintained implementation, example, guest, and
tool source. Test harnesses and scaffold inputs copied verbatim into generated
modules are explicitly excluded in [locus.toml](locus.toml).

The [controller runner](src/runtime/controller.rs) subscribes before recovery,
rereads the resource before invoking the reconciler, and saves the next schedule
through the store. [Memory](src/store/memory.rs) and [SQLite](src/store/sqlite.rs)
apply the [same lifecycle and revision rules](src/store/mutation.rs) within their
own atomic write boundaries. The [server](server/src/registry.rs) delegates
resource writes to a registered typed store after admission. The
[daemon](daemon/src/lib.rs) composes that server with a controller for pinned WASM
invocations.

`locus observe` examines supported references from the core crate root. It skips
conditional modules and cannot follow re-export chains. The wider workspace
relationships were traced in source.

On a new checkout under `/mnt/code`, create a per-checkout state directory on a
filesystem with available space and point `.locus` to it before the first
`locus work` call. For example, with an existing userspace state directory on a
filesystem outside `/mnt/code`:

```sh
setpoint_locus_state=$(mktemp -d "${XDG_STATE_HOME:-$HOME/.local/state}/setpoint-locus.XXXXXXXX")
ln -sT "$setpoint_locus_state" .locus
locus work onboard --onboarding --intent "Establish the Setpoint architecture baseline"
locus context setpoint.runtime --work onboard --brief
locus check --complete onboard --feedback docs/locus-onboarding.toml
```
