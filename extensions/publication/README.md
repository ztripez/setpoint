# setpoint-publication

Stage, verify, and publish a file under application-provided authorization. Use
`PublicationController` for new destinations and the `replacement` module for an
explicitly approved replacement.

## Install

Use Rust 1.93 or later.

```sh
cargo add setpoint-publication
```

## Publish to a new destination

Implement `Adapter<S>`, where `S` is your resource spec, and register
`PublicationController` with the Setpoint runtime. The adapter supplies the
journal, authorized paths, directory checks, transfer strategy, and output
handoff. Persist these decisions in your existing status type. `Phase`,
`Paths`, and `Approval` describe the controller's current view of that status.

The controller registers the staging finalizer before creating files, freezes
the authorized source and destination, and checks staging bytes before commit.
It validates authority and resource revision again before publication. After
commit it records Ready, retains the output independently of the source, and
cleans private staging.

A retry recovers a committed file after a lost acknowledgement by matching the staging and
destination inode and verifying the staged bytes. This check occurs before
cancellation and cleanup. Failed cleanup retains the finalizer and propagates
the error. Use `reconcile_resource` if you need the latest resource envelope
after a failed step.

## Replace an approved predecessor

1. Supply staging, destination, backup, swap, and lock paths using
   `replacement::Paths`. Call `replacement::prepare` with the approved
   predecessor evidence. Preparation retains a verified backup and holds the
   cooperative lock.
2. While the prepared transaction holds the lock, revalidate authority and
   parents. Call `Prepared::commit` to rename the verified swap atomically and
   sync the destination directory. Dropping the prepared transaction retains
   the original destination and backup.
3. After an interrupted acknowledgement, call `replacement::recover`. It
   verifies both the committed inode and the backup. `cleanup_swap` removes
   the private swap link. The application owns backup retention.

Use trusted parent directories and same-filesystem operations. These file
operations and the resource journal commit separately. The cooperative lock
coordinates participating writers.

See the [Rust API reference](https://docs.rs/setpoint-publication).
