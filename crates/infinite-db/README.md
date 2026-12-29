# infinite-db

InfiniteDB is a durable, parallel ledger of claims and their physical residence.
Every structure built from claims is a lens. Graph, place forest, zoom, and
space-filling curves are not stored.

Decisions are in [`SEMANTICS.md`](SEMANTICS.md). The stored shape is the storage
contract. New databases are format 10 on disk, or 11 when encrypted; formats 6
to 9 open as they are.

## The claim ledger

A claim is one assertion: an id, a revision, the session that asserted it, a
scope, a kind, endpoints, tags, an opaque payload, provenance, and a tombstone
bit. Storage appends claims. It does not edit them. A change is a new revision
of the same id. A delete is a tombstone revision. Supersession is per id.
Tags are not part of the residence key, and storage does not interpret them.

Writers do not block each other on a shared lock for unrelated ids. A slow
reader does not stall a writer. Storage does not reject a write because another
session holds the same id, or because a feed subscriber is behind.

## The four tiers

| tier | what it is | who owns it |
|---|---|---|
| Claims | the append-only ledger | storage |
| Truth layer | which claims count: frames, judgments, scopes, as-of, sealed cuts | storage |
| Residence | shards, blocks, session WALs, compaction, disk order | storage, internally |
| Lenses | graphs, forests, enclosure, curves, analytics | readers, outside storage |

Residence never changes an answer. A layout order, including a Hilbert or
pessimal order of chart blocks, changes cost only. Dropping the internal
indexes and rebuilding them from claims returns the same answers.

## What is not storage

Storage does not compute or guarantee:

- path, reachability, or cycle analysis beyond the incident lookup and the
  frame-scoped traversal kept for this release
- the place forest, zoom, center, periphery, or modularity
- hypergraph, bigraph, or higraph interpretations
- composition, open-name matching, or template instantiation
- flow vectors, density, grazes, or other geometric statistics

Those are readers. They consume the claim feed. The list of 0.4 tests that
belong to them is `docs/READERS_LEDGER.md`. Replication is 0.5.3
(`docs/SYNC_0_5_3_LEDGER.md`).

## Embedded use

```rust
let db = infinite_db::InfiniteDb::open(path)?;
let session = db.open_session()?;
db.assert_claim(&session, claim)?;
db.commit(&session)?;
```

`presence` and iteration by kind take a sealed cut. A live fetch does not.
When `commit` returns, `fetch`, `incident`, chart, judgments, and
`subscribe` all see that intent. Seal is the repeatable-cut and as-of tool.
`fetch_latest`, `live_ids`, `find_by_tag`, and `history` are the latest-live
reads. `incident(node, polarity, kind, view)` with `Some(kind)` returns only
that relationship kind. `cut_for_revision` pins those reads to one commit.
On the embedded profile a commit fsyncs the session WAL once; shard logs
and `commits.bin` are checkpointed. A commit that returns `Ok` survives
power loss. A commit that returns `Err` is not admitted later, unless the
error is `EngineError::CommittedWithError` (`err.is_committed()`): the WAL
fsync landed, reopen admits the intent, and a retry would write it twice.

By default every claim is indexed in memory: open reads every sealed block and
rebuilds the derived maps, so the largest database is bounded by RAM and open
time grows with the ledger. `memory_gate` records the bytes per claim.
`OpenOptions::saved_catalogue` keeps the index rows of sealed blocks on disk
instead, so a large database opens fast and small, for more disk and slower
lookups. `export_claims` and
`query_operation_errors` scan every claim.

One process opens a database at a time. `Database::backup` copies it while it is
in use, and `backup::restore` puts a copy back. For running it on a server, see
[INFINITEDB_ON_A_SERVER.md](https://github.com/joneseysinno/infinitedb/blob/main/docs/INFINITEDB_ON_A_SERVER.md).

`OpenOptions::encryption` encrypts a new database's files under a master key
that you keep: without it the ledger and its backups cannot be read, by you
either. See the `encryption` module. The `server` feature's connections are not
encrypted by this.

The `server` feature frames the same API on TCP. The Tokio accept loop does not
run claim handlers; those run on the request executor's threads. A full queue
returns `Busy`. Without `ServerConfig::auth` every connection gets the bind
grants, so such a server only binds to loopback; with a `TokenAuth`, a
connection must send `Hello` with a known token first. Idle connections close
after `ServerConfig::idle_timeout`.

The `fault-injection` feature exposes the `testing_*` hooks on `Database`,
which fail syncs, skip checkpoints, and observe commit stages. They switch
durability off, so only tests should turn it on; the crate's own
integration tests do.

## From 0.4

See [`docs/from_0_4.md`](../../docs/from_0_4.md). There is no data migrator:
no persisted 0.4 database was found. The 0.4.1 tree stays on branch `0.4.x`
at tag `v0.4.1`.
