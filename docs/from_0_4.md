# From 0.4

0.5.0 is a new database, not a wrapper around 0.4. 0.5.0 alone does less for
an application than 0.4: there is no place forest, zoom, higraph, or sync.
crates.io's published `infinite-db` before this release is 0.4.0. Read this
as the move from 0.4.0 (crates.io) or 0.4.1 (git tag `v0.4.1`).

Live index reads are eventually consistent with `commit`. Seal for
read-your-writes. `fetch` observes a committed claim without sealing.

Open a directory with `InfiniteDb::open`. Assert claims on a `WriteSession`,
then `commit`. A claim is invisible until that commit. Reopen reads it back
from the shard tail or from sealed blocks.

On the embedded profile, `commit` also certifies the session-log gates and
truncates that session's WAL to its header. Drop the session, or call
`WriteSession::close`, to delete the finished log. One session per command
does not leave files behind. A pending intent stays on disk until reopen
records it as interrupted.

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
| two-node sync | 0.5.1; see `docs/SYNC_0_5_1_LEDGER.md` |
| server request on the accept thread | the request executor, off the Tokio thread |

Writes of the same id from two sessions both commit. Storage does not pick a
winner by rejecting one of them. Latest revision wins when a reader asks for
presence. History stays until a `LatestOnly` compaction drops superseded blocks.
