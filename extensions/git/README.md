# setpoint-git

Declare a `setpoint/GitOutput.v1alpha1` resource to publish a content-addressed
manifest to an existing Git branch. One controller owns one configured branch.
It uses the installed Git CLI and the host's Git credentials.

## Install

Use Rust 1.93 or later.

```sh
cargo install --locked setpoint-git
```

## Prepare an output

Create the configured artifact directory and store the exact UTF-8 bytes of a manifest and of each declared file under their
lowercase SHA-256 digests in the configured artifact directory. The manifest
maps destination-relative file names to their bare SHA-256 digests.

```json
{"files":{"result.json":"<64 lowercase hex characters>","summary.txt":"<64 lowercase hex characters>"}}
```

Save a JSON spec as `spec.json` with the alias and branch from the host configuration.

```json
{
  "repository": "example-outputs",
  "branch": "outputs",
  "manifest": "sha256:<manifest digest>",
  "destination": "results/run-123",
  "commit_message": "Publish the result files"
}
```

The spec is immutable. It always requests a push. Destinations and file names
use slash-separated components made from letters, digits, dots, underscores and
hyphens. Each publication owns a directory, and its files are stored as ordinary
Git blobs. Use a new directory for a new result.

## Configure and run the publisher

Create `target.json` with the remote, branch, and paths owned by the publisher.
Replace the sample repository and paths with your own.

```json
{
  "repository": "example-outputs",
  "remote": "git@github.com:example/example-outputs.git",
  "branch": "outputs",
  "commit_url_prefix": "https://github.com/example/example-outputs/commit/",
  "artifacts": "/absolute/runtime/artifacts",
  "git_directory": "/absolute/runtime/git-publisher.git"
}
```

Keep the SQLite database and private bare repository in a dedicated writable
runtime directory. Use one database and private repository for this publisher.
Set up the branch and noninteractive credentials before starting it. Supply
credentials through Git's SSH or credential configuration.

```sh
setpoint-git serve /absolute/runtime/publication.sqlite3 target.json
setpoint-git submit /absolute/runtime/publication.sqlite3 target.json run-123 < spec.json
```

For PostgreSQL, replace the SQLite path with `--postgres /private/postgres-url`
in both commands. The file contains the connection URL. Continue to run a single
publisher on the designated Git host. See the
[database and migration guide](https://github.com/ztripez/setpoint/blob/main/docs/database-backplane.md).

Keep `serve` running in one terminal and submit from another. Repeating `submit` with the same
key and spec returns the existing resource envelope, including
`status.data.publication` with the confirmed commit and link when available.
A changed declaration under that key is rejected.

## Recovery and conflicts

The controller verifies all file hashes and checkpoints the remote, parent and
prepared commit before pushing. Retries reuse that commit when the parent is
unchanged. A fresh fetch confirms the exact commit even if the previous push
lost its acknowledgement. If another writer advances the branch while the
destination is free, the retry builds on the new head. An existing identical
directory can satisfy the output. An incompatible directory or ancestor is
reported in `status.data.problem` and left intact. Keep this branch on a
fast-forward policy for durable remote history.

## Rust API

Run `cargo add setpoint-git` and register `GitOutputController` with your own
Setpoint runtime and store. See the [Rust API reference](https://docs.rs/setpoint-git).
