# From 0.4

0.5.0 is a new database, not a wrapper around 0.4. 0.5.0 alone does less for
an application than 0.4: there is no place forest, zoom, higraph, or sync.
crates.io's published `infinite-db` before this release is 0.4.0. Read this
as the move from 0.4.0 (crates.io) or 0.4.1 (git tag `v0.4.1`).

When `commit` returns, `fetch` and live index reads see that intent. Seal
is the repeatable-cut and as-of tool.

Open a directory with `InfiniteDb::open`. Assert claims on a `WriteSession`,
then `commit`. A claim is invisible until that commit. Reopen reads it back
from the shard tail or from sealed blocks.

On the embedded profile, `commit` fsyncs the session WAL once and certifies
the session-log gates in memory. Shard logs and `commits.bin` are fsynced at
a checkpoint every 64 commits, and on seal, compact, and drop. A checkpoint
waits for in-flight commits, writes `meta/checkpoint.bin`, then truncates
only committed bytes of live WALs and deletes idle finished logs. One
session per command leaves files until that checkpoint or a clean close of
the database. Uncommitted claims of a dropped session live only in memory.
`InterruptedSessionIntent` is recorded when claim frames reached a synced
WAL without their intent.

A 0.4 data directory is not opened. Format V4 and V5 are rejected before any
new files are created. No persisted 0.4 database was found in this tree, so
this release does not ship a migrator. The 0.4.1 source stays on branch
`0.4.x` at tag `v0.4.1`.

What moved:

| 0.4 concern | 0.5 |
|---|---|
| hyperedge row | a claim with endpoints |
| position / Hilbert key | a `place` claim whose key is an `infinite-db-vkey` vector key; order is a residence cost |
| frame, judgment, branch, merge | the truth layer, still in this crate |
| flow vectors, density, universe graph | readers; see `docs/READERS_LEDGER.md` |
| two-node sync | 0.5.3; see `docs/SYNC_0_5_3_LEDGER.md` |
| server request on the accept thread | the request executor, off the Tokio thread |

Writes of the same id from two sessions both commit. Storage does not pick a
winner by rejecting one of them. Latest revision wins when a reader asks for
presence. History stays until a `LatestOnly` compaction drops superseded blocks.
