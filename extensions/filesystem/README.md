# setpoint-filesystem

Add the library with `cargo add setpoint-filesystem`. See the [Rust API reference](https://docs.rs/setpoint-filesystem).

Filesystem evidence and mechanics for Setpoint applications. This optional package
has no media types, inspection tools, downloader clients, registry or controller
runtime. Applications own authorization, finalizers and durable work journals.

The package owns the canonical `FileStamp`, `UnixFileAttributes`, `FileReceipt`
and `FileSource` types. These observations do not grant permission to modify a
path. A size/modification-time stamp is not a content digest or immutable identity.

`OwnedFiles` manages one resource's staging directory under an explicit namespace.
It validates filenames and namespaces, rejects unexpected file types, and removes
only its named staging/output files. Unexpected directory entries prevent cleanup
completion; the caller must retain its ownership record and finalizer on failure.
Opening the utility does not acquire per-resource files.

`copying::step` copies a bounded chunk to caller-owned staging, returns the next
durable offset, truncates an unacknowledged suffix on replay, and rejects missing,
truncated or source-aliased staging. Completion returns a size/time stamp and
SHA-256. The caller must persist each returned checkpoint before the next step.

`transfer::publish_new` commits explicitly authorized staging with a hard link.
It never replaces a different destination inode, even when the bytes match.
Replay accepts only the same regular inode, syncs the destination parent, and
leaves staging for caller-owned cleanup. Staging and destination must support
same-filesystem hard links; cross-device errors propagate without a fallback.

These path-based helpers require trusted, application-controlled directories.
They reject observed symlinks but do not defeat hostile filesystem races.
The caller validates parent directories and current source, destination and
cleanup authority. Hash reads require caller identity checks around the read.
Unix file identity is implemented; unsupported platforms fail explicitly.

ARR's publication writer uses the generic copy and non-replacing commit operations
after its existing media and authority checks. Its replacement, reflink, directory,
attribute, retention and cancellation state machines remain ARR-owned. Managed
imports, HTTP downloads and artwork staging share `OwnedFiles`.

The tests use plain bytes and text, including lost-checkpoint publication replay,
cleanup that retains an external published output, changed staging, same-bytes
collisions, symlinks, traversal and interrupted chunk copies.

```sh
cargo test -p setpoint-filesystem
```
