# setpoint-filesystem

Observe regular files, copy into resource-owned staging, and publish to a new
destination. The library supplies file operations for application controllers.
The caller owns authorization, finalizers, and the durable progress record.

## Install

Use Rust 1.93 or later.

```sh
cargo add setpoint-filesystem
```

## Use

1. Capture the source with `stamp` and `FileSource`. The stamp records size and
   modification time. Use the content digest when comparing byte identity.
2. Use `OwnedFiles` to manage a resource's namespaced staging directory. Retain
   the ownership record if an unexpected entry prevents cleanup.
3. Call `copying::step` with the last acknowledged offset. Persist the returned
   offset before the next step. A retry trims any unacknowledged suffix.
   Completion supplies a file stamp and a SHA-256 digest.
4. Call `transfer::publish_new` to hard-link verified staging into an authorized
   empty destination. An existing name is accepted only when it already refers
   to the staging inode. The caller cleans private staging after commit.

## Filesystem requirements

Use trusted application-controlled directories and validate parent directories
at the point of use. Path checks reject observed symlinks. They cannot prevent
unrelated processes from racing path operations. The identity checks use Unix
file identity, and publication requires same-filesystem hard links. Unsupported
operations return an error.

See the [Rust API reference](https://docs.rs/setpoint-filesystem).
