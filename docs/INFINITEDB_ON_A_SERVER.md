# InfiniteDB on a server

For an app that embeds infinite-db and runs on one Linux server, such as an AWS
Lightsail instance, with one database for each project and one for each company.
It needs 0.8.0. To run the TCP server instead, see
[INFINITEDB_ON_RENDER.md](INFINITEDB_ON_RENDER.md).

## Folders

A database is a folder. Put them all on one attached disk, away from the backups:

```text
/data/projects/1042/
/data/companies/acme/
/backups/2027-01-01T0300/projects/1042/
```

- **One process has a folder open at a time.** A second open, here or in another
  process, is `StorageError::InUse`. The lock ends with the process, also after a
  crash, so there is never a lock file to delete. When an app restarts, its old
  process must have ended first.
- **Use a local or block disk.** Some network file systems have no file locks, and
  there nothing stops a second process.
- **Never copy the folder of an open database with `cp` or `rsync`.** The files
  would be from different moments. Use `backup`.
- **Never copy single files from one database into another.** A log or a block does
  not say whose it is, and without encryption its claims would show up there.

## Backups

```rust
let report = db.backup("/backups/2027-01-01T0300/projects/1042")?;
if report.damaged.is_empty() {
    // Now older backups may go.
}
```

The database stays open. Reads never wait, and commits wait a few milliseconds
while the logs are copied. The wait grows with what is not sealed yet: right after
a 177 MB IFC model was imported (78 MB, nothing sealed) it was 0.25 seconds. The
backup holds every commit that had returned.

- Give each backup a new name. One that was interrupted leaves a folder that ends
  in `.partial`; delete it.
- `report.damaged` names files that are damaged in the database itself. Keep the
  older backups then: one may hold the only good copy.
- Copy backups off the server. A backup on the same disk does not survive the
  disk.
- A snapshot of the whole disk also works, because a database recovers from it as
  from a power cut. It is a good second line, and `backup` has the advantage that
  it is checked.

## Putting one back

With the app stopped:

```rust
std::fs::rename("/data/projects/1042", "/data/projects/1042.old")?;
infinite_db::backup::restore(
    "/backups/2027-01-01T0300/projects/1042",
    "/data/projects/1042",
)?;
```

`restore` compares every file with the backup's manifest and puts nothing in
place if one differs. `backup::verify` only compares. Try a restore into a spare
folder, and open it, before the first day and now and then after it.

Work done since the backup comes back from any ledger that synced after it: import
from that ledger as usual.

**A restored database takes the place of the old one.** Both have the same replica
id, so two of them in use at once would hand out the same names for different
work, and syncing them would go wrong. For a second copy that people write on,
such as one on a laptop, create a new database and fill it with `export_batch` and
`import_batch`.

## Several people at once

- **A save is whole.** Nobody sees half a commit. Two saves of the same records at
  the same moment leave one of them as the latest, whole, if each save is one
  `assert_claims` call.
- **Nothing is locked.** If two people open the same record and both save, the later
  save is what others see. The earlier one stays in the history, and
  `IntentCommitOutcome::collisions` tells at least one of the two. Compare the
  revision the person started from with the latest before saving, and ask them if
  it moved.
- **Load large imports in parts.** Other saves wait for a commit to finish. With a
  million claims in one commit they waited 2.6 seconds, with 10,000 in each commit
  0.08 seconds.
- **Open the folder that belongs to the project.** infinite-db does not know who may
  see which database. That check is the app's, and it is the only thing between two
  companies' databases. Never build the path from what a browser sent: look it up.

## Working offline

[`infinite-db-sync`](../crates/infinite-db-sync) and
[`infinite-db-server`](../crates/infinite-db-server) do what this section describes,
with the transport and the checks. Read on to do it yourself.

1. The laptop has a database of its own, created there.
2. When there is a connection, each side sends `export_batch` and the other calls
   `import_batch`. Sending something twice does no harm.
3. Both then show the same latest value for every record (D-050-93).

What the app has to bring:

- **The way there.** infinite-db makes and takes batches; it does not send them.
- **Who may send what.** `import_batch` checks the form of a claim and not whether
  its sender was allowed to make it. Check that before importing. Whoever may
  import can also date a claim.
- **A look at the clock.** The newest time wins, so a laptop whose clock is a year
  ahead wins for a year. Compare its clock with the server's when it connects.

## A server with 2 GB of memory

Measured with `examples/server_memory.rs`: 20 open projects of 60,000 claims each
(1.2 million together), on 4 CPUs and a local disk.

| | Default options | Options for a small server |
|---|---|---|
| All open | 1,155 MiB | 262 MiB |
| After reads and writes on all, and a backup of each | 1,214 MiB | 532 MiB |
| One record and its links read | 0.004 ms | 0.07 ms |
| Slowest commit | 11 ms | 26 ms |
| Longest a backup held up commits | 12 ms | 5 ms |

```rust
let runtime = EngineRuntime::new(RuntimeOptions {
    block_cache_bytes: Some(128 << 20), // for all databases together
    ..RuntimeOptions::default()
})?;
let mut options = OpenOptions {
    runtime: Some(runtime.clone()),     // the same one for each database
    saved_catalogue: true,
    index_memory_bytes: Some(4 << 20),  // for each database
    ..OpenOptions::default()
};
options.io.hot_segment_seal_threshold = 2048;
```

- **The last line matters most.** What is not sealed into a block stays in memory.
  A shard seals at 65,536 claims by default, so an ordinary project never would,
  and the other options would change nothing.
- An existing database gets there once it was written on and closed with these
  options, or sealed with `seal()` and closed.
- Close projects that nobody is using. Opening one took about 0.07 seconds.
- These numbers are the database alone. Leave room for the app and the system.

## Before the first day

- Keep the server's clock set by NTP.
- Watch the free disk space. A full disk refuses commits and does no damage, but a
  database cannot be opened on one. `OpenOptions::capacity_bytes` refuses commits
  earlier.
- Look at `checkpoint_health()`, `quarantined_blocks()`, `quarantined_session_wals()`
  and `torn_branch_logs()` after each open, and log what they say.
- If a database does not open because a log is damaged, restore the last backup.
  Without one, `repair_shard_logs`, `repair_commit_log` and `repair_branch_logs`
  keep what can still be read and put the damaged file aside.
- The TCP server of the `server` feature does not encrypt its connections. If you
  use it, keep it behind something that does, and set `ServerConfig::auth`.
