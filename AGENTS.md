# Setpoint architecture

- Run `locus` for component responsibilities and `locus context <component> --brief` to locate source.
- Register a scoped change with `locus work` and request its context with `locus context --work` before editing the mapped source. Keep [the map](architecture.locus) and its source annotations aligned with changes. Close with `locus check --complete <id> --feedback <project-relative TOML>`.
- Follow the [architecture map setup](README.md#architecture-map) on a fresh checkout. Keep generated Locus state outside `/mnt/code`.
