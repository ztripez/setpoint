# Changelog

## 0.1.1

- Streamline the kernel quickstart and public package documentation.
- Keep MCP discovery compatible with current stable Rust and Clippy.

## 0.1.0

- Publish the typed reconciliation runtime with in-memory storage and additive
  SQLite, PostgreSQL, and schema features.
- Provide typed REST/SSE hosting and an opt-in MCP adapter through
  `setpoint-server`. The daemon defaults to SQLite and supports PostgreSQL and
  MCP as separate features.
- Provide the WASM host, module bundle validation, `cargo-setpoint` tooling,
  daemon, SQLite-to-PostgreSQL migration tool, and optional controller crates.

Patch releases preserve documented Rust APIs and feature names. Breaking changes
during the 0.x series require a new minor release. Changes to the `/api/v1`
wire contract or persisted Setpoint envelopes require a versioned transition
documented in the changelog. Applications own migrations of their spec and
status payloads.
