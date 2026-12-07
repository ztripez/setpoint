# Setpoint database backends

SQLite is the default for local hosts. The optional `postgres` feature exposes
`PostgresDatabase` and `PostgresStore<S>` for embedding. Open one database and use
`database.store::<S>()` for each registered resource kind. Both durable stores
implement `Store<S>`, including cross-kind spec transactions.

## Run with PostgreSQL

For the daemon, enable the `postgres` feature. A PostgreSQL-only install uses
`cargo install --locked setpoint-daemon --no-default-features --features postgres`.

Give the host a private file containing its PostgreSQL connection URL. Use a
writable PostgreSQL primary and a database role that can initialize the
`setpoint` schema. On a network connection, configure certificate verification
such as `sslmode=verify-full` and the appropriate trust roots. The hosts use
session-scoped ownership locks and require a direct or session-pooled
connection. Run one designated Git publisher for the target branch. Its
artifact directory, Git credentials, and private Git repository stay on that host.

```sh
setpoint-daemon --postgres /private/postgres-url --module "echo=/path/to/bundle"
setpoint-git serve --postgres /private/postgres-url target.json
setpoint-git submit --postgres /private/postgres-url target.json run-123 < spec.json
```

Typed resource envelopes, historical events and schedules retain their
existing representation. PostgreSQL commits resource writes and their per-kind
watch counters together. Watches poll the counter and emit `Resync` for
committed changes. History-only writes and retry bookkeeping leave the
resource counter alone.

## Move a SQLite deployment

1. Stop the source and destination hosts, including resource submitters. Keep
   a consistent SQLite snapshot with any committed WAL state. SQLite's
   `.backup` command can produce a standalone snapshot.
2. Install the migration command with both database features.

   ```sh
   cargo install --locked setpoint --features sqlite,postgres --bin setpoint-migrate
   setpoint-migrate /path/to/snapshot.sqlite /private/postgres-url
   ```

3. Import into an empty PostgreSQL Setpoint schema. The command copies resources,
   event sequences and schedules in one transaction. It compares all imported
   rows with the snapshot before commit and prints their verified counts.
4. Switch the host to the PostgreSQL URL file and resume it. Keep the SQLite
   snapshot. A restart from that snapshot is only safe while PostgreSQL has
   accepted no new writes or published external effects.

The migration command opens SQLite read-only and uses memory proportional
to the snapshot size. If a connection drops during the destination commit,
inspect the destination before retrying.
