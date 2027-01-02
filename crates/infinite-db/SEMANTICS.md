# InfiniteDB 0.5 semantics

Decision records for the 0.5.0 core. This file is the record P0 of
`INFINITEDB_050_PLAN.md` asked for.

**History.** The 0.4.1 records stay on branch `0.4.x` at tag `v0.4.1`
(`SEMANTICS.md` in that tree). Superseded 0.4 records (D-T5, D-T6, D-T7, D-U*)
are marked there with a "superseded by" line. They are not deleted. `main` at
`d193986` is that tag. X5 removed the `legacy/` copy from this branch.

**Governing documents.** `STORAGE_CONTRACT.md` wins every disagreement about what
storage is. `IDENTITY_PLACEMENT_ORDER.md` governs identity, placement, and order,
including §7's truth-layer protection list. `BIGRAPH_PLAN.md` is not an execution
plan anymore; decisions it made survive here only where the contract keeps them.

P0 confirmation below was made by executing the 0.5 plan: the claim-feed design is
the contract's §7.2 text with no amendment, and the tree contains no persisted 0.4
database to carry forward.

---

## Carried from the storage contract

### D-SC1 — Claim shape

§3 of the storage contract is the stored schema. Content records, hyperedges,
positions, and judgments share one `Claim`. A hyperedge is a claim with endpoints.
A content record is a claim without them.

### D-SC2 — Generic tags replace per-feature fields

Supersedes the codec parts of D-B16 (attachment mode) and D-B17 (region labels).
Both become reader tags. Their semantics are unchanged and move to the higraph
reader. Storage reserves no tag ids.

### D-SC3 — Positions are vector keys; the curve is layout only

Containment and box tests are per-axis prefix tests. Interleaving happens only in
serialization order. Curve addresses are not identity.

### D-SC4 — Chart blocks are trie cells

Chart blocks are trie cells over vector keys, split one bit at a time on a
per-block adaptive lane. A block descriptor is the cell key.

### D-SC5 — Center reservation is retired as a storage invariant

D-T5 and D-T6 used the dyadic parity property of finite Hilbert curves to keep
hierarchy levels from colliding. Hierarchy is now carried by `place` claims and
typed key segments, so no geometric slot is needed. The theorem stays recorded as
history in the 0.4.1 file. Center-reservation tests are retired. The F1/F1b bug
class is removed, not fixed.

### D-SC6 — Storage-internal index list is closed

The list is id, incidence, chart, judgment, and feed (§9 of the contract, feed
included by D-SC7). D-050-22 adds the latest-claim, live-id, and tag maps on
each shard view. D-050-24 adds kind to incidence rows. Adding an index needs
a decision record. No registration API for subscribers is exported.

### D-SC7 — Claim feed

**Confirmed at P0.** No amendment to the contract's §7.2 design.

Storage exposes a resumable, version-vector-cursored stream of admitted claims,
per session, in revision order. Reader indexes are hosted above storage and are
not subscribers on the internal derivation bus. A cursor older than retention
returns `FeedError::BehindRetention { oldest_available }` and never a partial
stream. Storage never waits on a reader. Bootstrap is snapshot plus tail.

The feed index joins the closed list. Its physical shape is a `(session, revision)`
map, recorded at F3. Session WALs are truncated at an embedded checkpoint and
again after recovery, so sealed log segments are not there to resume from. The
ordered index is what still answers "claims after this version vector". P2
timings were not available, so the choice is this durability constraint. The
retention floor is a version vector on the layout descriptor (`indexes/layout.bin`);
it does not delete claims. A cursor component older than that session's floor
returns `FeedError::BehindRetention` and no claims. Either the index or retained
segments would have satisfied this decision; the index is the one that can.

### D-SC8 — Other derived subscribers move to reader indexes

Flow vectors, ephemeris grazes, density statistics, the edge locator, and any
home, boundary, or enclosure index consume the claim feed. They are not storage.

### D-SC9 — Tag sets are varint maps

A tag set is a sorted map of `(TagId: u32, value: u64)`. Encoding is a count,
then delta-encoded keys and values in LEB128. One canonical byte sequence per set.

### D-SC10 — Vector keys are axis-agnostic bit-string prefixes

Length is in bits. Each lane has a closed/open flag. Axis type is a tag interpreted
by whoever builds keys, not by storage. Measured axes are dyadic. Structural and
relational axes follow the data's own subdivision. Storage indexes only keys
someone asserted. Derived keys are reader indexes on `infinite-db-vkey`.

### D-SC11 — 0.5.0 is a new core, not an in-place refactor

Measured on `main` @ `d193986`: 52% of `src/` is coupled to Hilbert or curve keys
and 26% more to positional identity or the space registry, concentrated in
`concurrent_db.rs` and `engine/query.rs`. The truth layer and the durability
machinery are nearly uncoupled. The new core is built against the contract. The
truth layer is transplanted. 0.4.x is frozen on a maintenance branch. The only
permitted edits to transplanted truth-layer files are type renames forced by
`NodeId` replacing positional identity, plus the import paths the new crate layout
requires. Anything more needs a decision record.

---

## Carried from identity, placement, and order

### D-ID1 — Id shape

`NodeId(u128)`, random via `getrandom`. Never derived, never reused, no
coordination, no information from the value about where the node sits.

### D-ID2 — Id to block index

**Recorded at R2.** The per-block filter is the sorted set of `NodeId`s in the
block. P2 did not record point-lookup timings, so a compact hash filter is not
justified: lookup has to be exact, and the block is already sorted by
`(id, revision)`. The in-memory map is `NodeId → BlockId`, rebuilt from those
filters on open and replaced atomically with the shard view on seal and
compaction.

**Amended by D-050-51.** The map and the in-memory filters are gone. Each
revision's row in the shard view names the block that holds it, so a
lookup goes to exactly one block and binary searches it. The block file
still stores the sorted id list, and decode still checks it.

### D-ID5 — Migration

**Confirmed at P0.** No persisted 0.4 database is in this repository, and the 0.4.1
record D-F4 already states that no pre-D-T7 persisted databases exist in any
release. 0.5.0 refuses V4 and V5 directories with
`StorageError::UnsupportedFormat { found, supported }` and does not write them.
There is no offline migrator in 0.5.0. If a persisted database turns up later,
X4 grows an offline migrator and nothing in the engine starts reading old formats.

### D-ID7 — Retention granularity

Compaction and retention stay at block granularity. A block is the unit that is
kept or dropped. History that a retained block still holds remains answerable.

D-ID3 (at most one containment per node per resolved frame) and D-ID6 (position is
an ordinary assertion) are reader rules from `BIGRAPH_PLAN.md`. They are not
storage write-validation rules. Storage accepts a second `place` claim; frames and
the place reader report the conflict.

---

## Decisions of this plan

### D-050-1 — Repository layout

Tag `v0.4.1`. Branch `0.4.x` from it, frozen to security and data-loss fixes.
On `v0.5-dev` the repository is a Cargo workspace:

- `crates/infinite-db` — the core
- `crates/infinite-db-vkey` — vector keys, no dependency on the core

The 0.4.1 crate was package `infinite-db-0-4-legacy` under `legacy/` while the
core was transplanted. X5 removed that directory. Branch `0.4.x` at tag
`v0.4.1` still has it. Transplants into `crates/` are copies, not wrappers.

### D-050-2 — Crate split

`infinite-db` features: `embedded` (default), `server`, `reader-sdk`.
`infinite-db-vkey`: `no_std`-friendly core, `std` default. Readers are separate
crates later. The vkey crate is versioned with the core and usable alone.

### D-050-3 — Sync ships in 0.5.3

0.5.0 is embedded plus server. 0.5.1 is F-1 through F-10: session-log
retirement, atomic commit visibility, and the latest, live, tag, history,
and as-of reads. 0.5.2 is F-11, F-12, and F-13: one WAL sync per embedded
commit, `incident` filtered by kind, and scope-cost `live_ids` /
`find_by_tag` / sealed latest reads. Sync needs Merkle leaves keyed by id and a
rewrite of delta, outbox, and replicate around claims. `merkle.rs` and the
conflict queue transplant in 0.5.3. Callers who need 0.4.1 replication stay
on `0.4.x`.

### D-050-4 — Residence engine

The custom engine is transplanted: session WAL, fast segments, hot segments, NVMe
block store, compaction. No external key-value engine in 0.5.0. Revisit only for
reader-owned indexes.

### D-050-5 — SIMD

`std::arch` intrinsics behind runtime feature detection: AVX2 and BMI2 on x86_64,
NEON on aarch64. A scalar reference for every kernel. No nightly features. GFNI is
optional behind detection. Every SIMD kernel is tested against its scalar reference.

### D-050-6 — No 0.4 API shim

The 0.5 API is designed against the contract. Tests port by semantics. Their
assertions become golden cases. The old API is not wrapped.

### D-050-7 — Reader-side 0.4 modules leave the core

`universe`, `universe_graph`, `nexus` (core and engine), `nexus_codec`,
`transfer`, `port`, `ephemeris` (core and engine), `signal`, `flow_vector` (core
and engine), `flow_vector_index`, `density_stat`, `placement_mirror`, and
`infinitedb_core/placement` stay in `legacy/` as reference for `READERS_PLAN.md`.
Their tests are on the reader ledger, not the core ledger. Flow vectors are ported
once, as the F5 example of a reader index.

### D-050-8 — Frame-scoped traversal stays in the core

`traverse_in_frame` stays as the graph reader's reference implementation for
0.5.0. It reads the incidence index. Moving it out is a later gate
(`G-TRAVERSAL-READER`).

### D-050-9 — Hilbert moves to vkey as a serialization order

Skilling's algorithm moves into `infinite-db-vkey` as one optional block order
(`Order::Hilbert`), beside `TrieDfs` and `Morton`. Nothing else in the core may
call it.

### D-B5 — Chart specs are immutable

Confirmed for 0.5.0, closing the contract's open question. A `chart` claim is
immutable once admitted. Re-specifying it is rejected. A different chart is a new
node. C5 enforces this.

### D-050-10 — Vector-key spill

A lane's fast path is the first 64 bits of the prefix, stored in a `u64`. Bits
past 64 are a big-endian spill (`Box<[u8]>` in memory, inline in the byte
encoding). Spill bytes are compared only when the fast path and the overlapping
bit length tie. Lengths 63, 64, and 65 are the boundary the tests must hit.

### D-050-11 — Feed retention

Default retention follows D-ID7: feed history for claims that still live in a
retained block, expressed as a floor revision (or version vector) in the layout
descriptor. A resume from a cursor older than that floor returns
`FeedError::BehindRetention { oldest_available }`. There is no per-reader
retention and no silent gap.

### D-050-12 — `member` has no storage shape rule

Confirmed at P0. `member`, `port`, `decomposition`, and every other structural
kind are ordinary claims. If a storage guarantee later needs one of them, it joins
the reserved-kind table by a decision record.

### D-050-13 — Where the rebuild test runs

`scripts/check.sh` runs the fixture-sized rebuild (F4). The P2-shaped run
(64 members, 48 connections, 48 place claims, one commit) is
`tests/spec/invariants.rs`. It is not the fixture filter in `check.sh`.

---

## INV-PARALLEL-SCALING thresholds (P2)

Measured on the machine in [`docs/baseline_0.4.1.md`](../../docs/baseline_0.4.1.md).
A comparison on any other machine does not satisfy the gate.

Absolute 0.4.1 numbers were never recorded. See D-050-17. The gate, if a
denominator is later pasted into that document:

- At N = `available_parallelism` (32 logical processors on the recorded machine),
  write throughput of unrelated ids must be **at least 1.00×** the 0.4.1 (a)
  throughput. A single run in `[0.90×, 1.00×)` is not a pass; it is rerun once.
  If the rerun is still below 1.00×, the regression is explained in a decision
  record before any release, or the release stops.
- Frame-query reader **p99** while those writers run must be **at most 1.25×**
  the 0.4.1 (c) p99.
- (b), (d), and (e) are recorded so a regression concentrated in one hot space,
  in distant-endpoint hyperedges, or in bulk import is visible. They are not
  separate numeric gates unless a later record says so.

The id index (D-ID2) is the first place to look if point lookup disappoints.
That disappointment is not a reason to bring positional keys back.

### D-050-15 — Legacy stays complete while files are transplanted

`git mv` of one source file out of `legacy/infinite-db-0.4` would delete it from the
crate `cargo test --workspace` still builds, and would remove the baseline the
P2 benches measure. The whole crate was `git mv`'d in P1, and that history is
intact. Individual transplants into `crates/infinite-db` are copies, edited only
as the contract allows (type renames, and the fields D-050-16 adds). X5 removed `legacy/`. The frozen 0.4.1 tree, including the criterion harness,
lives on branch `0.4.x` at tag `v0.4.1`. Both refs are the commit `main` already
held (`d193986`). They were missing from the remote at review time and are
published there now. Publishing them does not create a measured 0.4.1 denominator.

### D-050-16 — Matrix fields on the claim

The contract's claim diagram does not list `directionality` or `valid_to`. The
0.4.1 validation matrix needs both: directionality so "polarity on an undirected
edge" stays a distinct error, and `valid_to` so a window that ends before the
claim's revision is rejected locally. They are storage fields, not reader tags.
Everything else in the diagram is unchanged.

### D-050-17 — The ratio gate has no measured denominator

`docs/baseline_0.4.1.md` still says `(pending)` for scenarios (a)–(e). No 0.4.1
criterion sample was captured on the reference machine, so INV-PARALLEL-SCALING
cannot be evaluated as a ratio. This release does not claim the ratio passed.
It is not blocked on a ratio that has no denominator, and it is blocked from
stating a pass. Publishing `0.4.x` and `v0.4.1` does not by itself create the
denominator: both harnesses have to be run on the P2 machine and the 0.4.1
numbers pasted into the baseline document.

The 0.5.0 review (see `INFINITEDB_050_REVIEW.md`) found that D-050-17 had been
used to waive the gate rather than measure it. That waiver still stands. Scenarios
(f) and (g) in `tests/scaling.rs` are correctness tests (eight sessions placing
into one container, and a 1,024-node re-place). `benches/ifc_ingest.rs` and
`tests/scale_gate.rs` are a different gate: per-commit latency at 90% fill must
stay within twice the latency at 10% fill, which is the O(N²) check the small
scenarios could not see. None of those is an INV-PARALLEL-SCALING pass.
`tests/reader_clone_gate.rs` is the live-reader gate from the 5f5a0f8 retest:
one reader, caught-up time at most 1.5× the no-reader run, derivation within
1s of the last commit. `benches/castle_threaded.rs` is that measurement on an
IFC file. `synthetic:N` runs it without one. `tests/memory_gate.rs` is the
memory gate from the 9e33535 retest: peak resident set for a 100k-claim ingest
stays within 1.2× the recorded per-claim baseline. Row lists are
reference-counted `Vec`s. An `imbl::Vector` per row allocates a chunk for a
single element and fails that gate.

### D-050-18 — Live index reads lag commits

Derivation of incidence, chart, judgment, and the feed runs on one thread.
Amended in 0.5.1: `commit` returns only after that thread has applied the
intent. Lag is allowed only for a commit that has not returned.

Amended by D-050-46: derivation now runs behind the commit, on one global
worker plus one incidence partition per shard, and `commit` no longer waits
for it. The promise below is unchanged, because the read waits instead: a
returned `commit` is still visible to the next `incident`, chart, judgment
or `subscribe` read, which waits for the batches already submitted.

- `fetch` reads the shards. It does not lag.
- `incident`, `chart_cell`, `chart_box`, judgment lookup, and `subscribe` on
  a live view wait until indexes have applied every batch already published
  to shards. A returned `commit` is visible to those reads. The same calls
  on a sealed cut wait until derivation has applied every batch the cut
  admits. `seal` stays the repeatable-cut and as-of tool.
- Wire `Commit` is the same boundary. A following `Incident` or chart read
  on that connection sees the batch. Seal is still required for a
  repeatable cut.

**INV-WRITE-LOCAL, amended.** No write path takes a lock shared with writers
of unrelated ids. A single bounded `sync_channel` into the one derivation
thread is allowed. It is not a lock. When derivation falls behind, the bound
applies backpressure to every writer, including writers of unrelated ids.
Per-shard derivation queues are not in 0.5.0. D-050-46 adds them: the global
worker feeds one bounded channel per incidence partition. Each is still a
channel, not a lock, and writers never touch them. `tests/lock_gate.rs` still
fails a shared lock. It does not scan for channels. This record is the
exception, not a second allow-list.

### D-050-19 — 0.5.0 ships with X2 and X3 open

X2, the INV-PARALLEL-SCALING ratio, stays waived by D-050-17. X3 (full-dataset
rebuild, physical independence, and order-cost) has fixture-sized coverage
only. Both stay open in 0.5.0. The release does not claim either one passed.

### D-050-20 — Embedded session logs retire themselves

Session WAL retirement still uses the three gates from 0.4.1: sealed through
the highest revision, collision evaluation through it, and replication
confirmed through it. Embedded `commit` now records those facts itself.

- Shard publish is the sealed gate. `commit` itself waits for indexes, so a
  returned commit is visible to live index reads (D-050-18, amended).
- Collision evaluation already runs inside `commit_session_intent`.
- [`ReplicationGatePolicy::NotApplicable`](src/replication_gate.rs) certifies
  replication. `Required` waits for an explicit replication mark.

Embedded `commit` certifies those marks in memory. A checkpoint (every 64
commits, and on compact and drop of the database; on seal too until
D-050-64) fsyncs shard tails
and `commits.bin`, persists the `.retire` markers (`Required` only since
D-050-54), then truncates live
session WALs and deletes idle finished logs. Until that checkpoint the WAL
still holds a second copy of the claims; recovery rebuilds shards and
`commits.bin` from it (D-050-23). The intent checkpoint stays on the log
until shard publish succeeds. Recovery still needs it if the process dies
between that WAL fsync and the shard write.

`WriteSession::close` and the last drop of a session leave a finished WAL
until the next checkpoint, unless the log is already truncated to its
header. Since 0.5.2 a dropped session's uncommitted claims live only in
memory, so reopen no longer records `InterruptedSessionIntent` for them.
`InterruptedSessionIntent` now means claim frames reached a synced WAL
without their intent, which only `Required` and the two-step
`sync_session_wal` path can produce. A live writer blocks `retire_session_wal`. Open
replays leftover logs, then deletes finished `.wal` and orphan `.retire`
files. Quarantined corrupt logs stay. `Required` replication still
truncates the WAL on commit and waits for an explicit replication mark
before a log may be deleted.

Embedded callers rely on `commit` to mark the gates. The public mark and
retire methods remain for a replication target.

### D-050-21 — An intent is visible entirely or not at all

`commit` holds every shard of the intent unpublished, writes every shard
tail, then publishes every shard view together. A concurrent reader sees
none of the intent or all of it. If a shard fails before publish, none of
the views change. On the embedded profile the returned commit is durable
because the session WAL was fsynced; shard tails are fsynced at the next
checkpoint (D-050-23). `Required` still fsyncs every shard tail before
publish. The intent checkpoint stays on the session log until publish
succeeds. Recovery finishes the intent from that checkpoint, or records
`InterruptedSessionIntent` when the checkpoint never landed. A reopen
therefore sees all of a checkpointed intent or none of an uncheckpointed
one.

### D-050-22 — Latest-live tag index

Each shard view keeps the latest claim of every id, the revision count
since the last tombstone, a latest-live tag index
`(scope, TagId, value) → NodeId set`, a live-id set per scope, every id
ever written in a scope, and a per-id revision list of revision, session,
tombstone, scope, and kind. Kind is a filter after a tag lookup. Those
maps update when a segment is published, sealed, or compacted, and they
rebuild from claims on open. They have the same visibility as `fetch`,
not the derivation thread. Tags stay opaque: the index keys the
`(TagId, value)` pairs the claim already stores. `find_by_tag`,
`live_ids`, `query`, `fetch_latest`, and `revision_count` read these
maps. A live list costs the ids in that scope. A sealed latest read
walks the revision list and loads one claim when the payload is needed.

As-of of one commit is the version vector recorded in `meta/commits.bin`
when that commit published. The file stores the sessions whose ceiling
moved, and `cut_for_revision` replays those deltas to recover the vector.
`SealedCut::at_ceiling` remains an HLC stamp ceiling for tests that want
one. After a crash before the next embedded checkpoint, open rebuilds a
lagging `commits.bin` from the session WALs before the handle is served.

### D-050-23 — Embedded commit durability is one WAL sync

On `ReplicationGatePolicy::NotApplicable`, `commit` writes the pending
claim frames and the intent as one buffer, then fsyncs the session WAL
once. That fsync is the durability boundary. Shard tails, `commits.bin`,
and `.retire` markers are written without fsync and become durable at a
checkpoint. Each intent frame carries a monotonic commit sequence so
recovery can rebuild `commits.bin` in commit order across sessions.

A failed WAL sync rolls the intent frame back and keeps the session's
pending claims, so the same `commit` can be retried. If that rollback
itself fails, the writer is poisoned: later appends fail, and `discard`
still drops pending. The last intent of a poisoned session may or may not
be admitted on reopen.

On the embedded profile, `commit` never returns `Err` after publish.
A checkpoint failure is stored in `checkpoint_health` and retried on the
next commit. A `commits.bin` append failure after publish is treated the
same way; until the next checkpoint rewrites the log from the WALs,
`cut_for_revision` for that commit returns an error. Explicit
`checkpoint`, `compact`, and close still return the error (`seal` does not
checkpoint since D-050-64).
`Required` still propagates both failures.

`commit_seq` is taken before the WAL sync; `commits.bin` is appended in
publish order. Under concurrent commits a rebuilt `commits.bin` can order
two overlapping commits differently than the live file did. As-of order
between commits that overlapped in time is the `commit_seq` order after a
crash and the publish order before it; both are valid serializations.
Gaps in `commit_seq` are allowed.

A checkpoint fsyncs every dirty shard tail, fsyncs `commits.bin`, persists
retirement markers, truncates live WALs, and deletes idle logs whose last
frame is an intent. Drop of `Database` checkpoints. `Required` keeps the
0.5.1 path: shard and `commits.bin` fsync on every commit, and the WAL
truncates when `commit` returns.

### D-050-24 — Incidence rows carry kind

The incidence index stores the claim `Kind` on every row and keeps a second
map keyed `(node, kind)`. `incident(node, polarity, kind, view)` with
`kind = None` is the previous lookup. `Some(kind)` walks only that kind's
rows, then applies the same latest-live or latest-admitted and polarity
filters. A later revision that changes kind is visible only under the
latest admitted kind. This extends the closed incidence index (D-SC6). It
is not a new subscriber.

### D-050-25 — Checkpoint is a barrier

Embedded commits hold `commit_gate` shared from WAL append through publish
and `commits.bin` append. A checkpoint holds it exclusive, so every commit
whose WAL it truncates is already in the shard tails it fsynced. Lock order
is gate, then the session writer mutex. `assert_claim` takes only the
writer mutex.

Checkpoint truncates a live WAL with `truncate_committed_keep_pending`:
the file returns to its header and the in-memory pending claim frames stay.
`truncate_to` still clears pending, and is reserved for recovery, `Required`
truncate-on-commit, and discard.

After every shard `sync` succeeds, the checkpoint writes `meta/checkpoint.bin`
with the fsynced shard lengths and `commits.bin` length. Open treats a torn
or zero-filled shard or commit-log tail past that length as crash residue
and truncates it. A bad record below the checkpointed length is corruption
and fails open. A 0.5.1 directory has no `checkpoint.bin`; the same loader
then treats a stop past the last decodable record as a torn tail.

### D-050-26 — A checkpoint floor belongs to one tail

A seal writes the tail into a block, fsyncs the block directory, and then
truncates the tail. A checkpoint's tail length is therefore a floor only for
the tail it measured. `meta/checkpoint.bin` version 2 (`IDB_CKP2`) records
each shard's next block number beside its tail length. On open, a block
numbered at or above that number was sealed after the checkpoint, and that
shard's floor no longer applies: a tail shorter than the old length is a new
tail, and the WAL replays any claims it lost. Without such a block, a bad
record below the floor is still corruption and fails open. A version 1
record has no block numbers and keeps the D-050-25 rule. Automatic seals no
longer run inside `PublishHold`; the commit asks each shard to seal after the
publish, and a failed seal is reported through `checkpoint_health` instead
of failing a commit that is already durable and visible (audit C2).

### D-050-27 — Live reads across shards see whole intents

D-050-21 promised that a reader sees all of an intent or none of it, but each
shard published its own view, so a read across shards could see one shard
after a commit and another before it (audit C3). An intent that spans
shards now publishes every shard view while holding `publish_gate`
exclusive. `Database::live_view` and `InfiniteDb::live_view` load every
shard's view while holding it shared and return a `LiveView`: every read
through one `LiveView` sees whole intents and keeps its picture while held.
`live_ids`, `find_by_tag`, and `query` with `ReadView::Live` read through
one `LiveView` each. Two separate calls are two pictures; use one
`LiveView` for reads that must agree.

The exclusive section is only the in-memory publish: tail writes happen
before it and seals after it. A one-shard intent is one pointer swap and
does not take the gate, so INV-WRITE-LOCAL still holds for writers whose
intents stay in one shard. Two intents that each span shards serialize only
for their publish step, and the lock audit counts that as a shared
acquisition. Live index reads (`incident`, chart, judgments) are separate
structures and are not covered by `LiveView`.

### D-050-28 — Directory entries are durable

A file's own fsync does not make its name durable. Every create, rename, and
unlink the engine depends on fsyncs the parent directory through `fsio`:
blocks, session WALs and `.retire` markers, shard logs, `commits.bin`,
snapshots, `format_version.bin`, `shard_count.bin`, persisted counters, the
branch registry and overlays, the index layout floor, and reader cursors.
Files that were rewritten in place (counters, branch overlays, reader
cursors) are now written to a tmp file and renamed. A new directory's
parent is fsynced too. On non-Unix targets the directory fsync is a no-op
(audit H5).

### D-050-29 — The shard count is fixed at creation

Ids route to `hash(id) % shard_count`, so a database opened with another
count hides claims and splits one id's history across two shards.
`meta/shard_count.bin` records the count on first open; opening with a
different `OpenOptions::shard_count` fails with
`StorageError::ShardCountMismatch` before anything is written. A database
from before the record is accepted when its shard files fit in the
requested count, and the count is recorded from then on. To change the
count, export the claims and merge them into a new database (audit H1).

Amended by D-050-48: the count recorded here is now the *base* count. It is
still fixed and still checked, but a shard can split, so the live number of
shards can be higher.

### D-050-30 — Blocks load each claim once

Compaction writes the merged block, then deletes the blocks it replaced, so
a crash between the two leaves a claim in two blocks. Opening a shard keeps
each `(id, revision)` from its newest block. An older block whose every
claim a newer block holds is deleted, since those claims are durable in the
newer block (audit H2). Compaction no longer drops superseded blocks
(D-050-36), so a crash mid-compaction can only leave a claim twice, never
lose one.

### D-050-31 — An error after the WAL fsync says it committed

Once a commit's WAL fsync lands, the intent is committed: reopen admits it.
Any failure after that point is returned as
`EngineError::CommittedWithError`, and `EngineError::is_committed` is true
for it and false for every other error. The caller must not retry such a
commit, because a retry writes the claims again under new revisions. Until
reopen, the process may show none, some, or all of that intent. When a
shard's tail flush fails, every shard releases its held batch and the torn
bytes are truncated from that tail, so later appends and the next
checkpoint stay valid (audit H3).

### D-050-32 — A torn WAL frame ends replay, not the session

`sync_group` writes frames and the committed-length header and fsyncs once,
so a power loss can keep a header that names bytes that never reached the
disk. Recovery reads a session WAL frame by frame and stops at the first
frame that is incomplete, runs past the committed length, or fails its
checksum. Frames before it were fsynced by earlier groups, so only the group
in flight is lost. A frame's length is checked against the bytes left before
anything is allocated. The log as found is copied to
`sessions/{id}.wal.torn` and `Database::torn_session_wals` lists the
session with the reason. A bad magic or a frame whose checksum holds but
does not decode still quarantines the log. Mid-log corruption is now
treated the same way as a torn tail: replay keeps every commit before it
(audit H4).

### D-050-33 — "Latest" is stamp order; a commit says when it lost

A claim's latest revision is the one with the newest stamp, not the one
whose commit finished last. D-050-93 says which is newest when two stamps
have the same time. Collisions are computed after the intent
publishes, against the published view, and leave out the intent's own
rows, so of two commits racing on one id at least one reports the other.
`IntentCommitOutcome::superseded` lists the ids where a newer revision was
already visible when this commit published: the commit is durable, but its
value is not the latest (audit M8).

### D-050-34 — Blocks carry a checksum; a bad block is quarantined

`write_block` appends a trailer, `IDB_BSUM` and a blake3 hash of the block
body. The block format stays version 6: a block without the trailer still
reads, and older readers ignore the trailing bytes. Every count in a block
is checked against the bytes left before anything is allocated. A block
that fails to decode or fails its checksum is skipped, left on disk, and
listed by `Database::quarantined_blocks`; the rest of the shard opens. The
next block number comes from the newest block file name, so a quarantined
block's number is never reused. A shard tail length past the end of the
file is treated as a torn tail (audit M6).

### D-050-35 — A branch merge commits through its own session

`merge_branch` opens a session, asserts each applied claim, and commits, so
a merge has a WAL record, a commit stamp, and a revision per claim like
any other commit. `merge_claims` records one commit per source session over
that session's revision span. Imported claims are not re-validated against
the target's charts: they were valid where they were written, and a
re-check would reject claims whose charts the import has not created yet
(audit M7).

### D-050-36 — History is testimony and is never dropped

`CompactionPolicy::LatestOnly` is retired. Compaction rewrites every claim
and drops none, so `KeepAll` is the only policy; the enum is
`#[non_exhaustive]` so an archival tier that moves blocks without dropping
them can join it later. A tombstone buries a claim and never erases it. A
sealed cut gives the same answer forever: a cut that read a claim as present
still reads it as present after a later tombstone, a compaction and a
reopen. A read below an in-memory index floor returns an error and never
answers as if the id had never been written.

### D-050-37 — Indexes may prune; storage never does

The vkey trie removes a cell once its last item is removed, so an emptied
region of key space goes back to having no cell at all. That is correct for
an index, which only answers "what is here now". Storage keeps the scar: an
id whose history ends in a tombstone is buried, not silent. Code that needs
to tell the two apart asks storage (`Database::presence`), never an index.

### D-050-38 — The absence vocabulary

Every kind of absence has its own name, and no public answer merges two of
them without saying so. Three anchor terms: **void** is a container with no
occupant, **empty** is an occupant with no value, **present** is an
occupant with a value.

| Term | Meaning | Where it lives |
| --- | --- | --- |
| Void | Bounded, allotted capacity that holds nothing and is ready for use | Space (physical, virtual, logical); not a ledger state |
| Silent | No claim about this id at the cut; open-world, never read as false | `Presence::Silent` |
| Empty | The id and kind are claimed; the value is pending | Payload state |
| Present | The id is claimed and has a value | `Presence::Present` |
| Blank | Answered, and the answer is nothing, on purpose | Payload state |
| Buried | The latest revision is a tombstone; history is kept | `Presence::Buried` |
| Exhumed | A buried claim restored by a claim that names what it restores | Claim |
| Ended | It was true and stopped being true, in world time | Claim validity |
| Denied | A claim that its subject has none (known absent) | Claim flag |
| Contested | Sources disagree | Reader lens |

`Presence::Void` is renamed `Silent` and `Tombstoned` is renamed `Buried`;
the wire tags (0, 1, 2) do not change. `VoidOr` is `SilentOr` and
`VoidState::is_void` is `SilentState::is_silent`. The module `void` is
`presence`; `void` and `VoidOr` stay as deprecated names for one release.
`Presence` is `#[non_exhaustive]`, so later states can join it.

### D-050-39 — No answer merges buried and silent without saying so

`Database::presence_in(id, view)` and `LiveView::presence(id)` give the
three-way answer under any `ReadView`, live or sealed. `fetch_latest` still
returns `Option<Claim>` and its docs say that `None` merges silent and
buried. Indexes answer with `Standing` (silent, buried at a revision, or
live at a revision) rather than an `Option` of a revision. The reader's
`FeedSource::presence` and `FeedSource::buried` expose the buried ids that
its join already kept.

### D-050-40 — A tombstone carries a headstone; exhumation names its grave

A tombstone may carry a `Headstone`: a `BurialReason` (unstated, recorded
in error, withdrawn, superseded, or other words) and the revision it buries.
A tombstone written without one, including every tombstone written before
this decision, reads as `BurialReason::Unstated`. `InfiniteDb::bury` writes
one. Restoring a buried claim is an exhumation: a live revision that names
the buried revision it restores and why (`InfiniteDb::exhume`). Presence
reports the restored claim as present, and history shows the burial and the
exhumation; nothing is removed. Exhumation is allowed whatever the burial
reason. Restoring a claim buried as recorded in error must say why the
error call was wrong; validation is local, so it checks that the reason is
not empty and leaves its content to the writer. Validation refuses a
headstone on a claim that is not a tombstone, an exhumation that is itself
a tombstone, and an empty reason.

### D-050-41 — Empty and blank are payload states

A claim's `PayloadState` is `Value` (the bytes are the value; zero bytes is
a zero-length value), `Pending` (empty: the idea is declared and its value
is still to come) or `Blank` (answered with nothing, on purpose). Pending
and blank carry no bytes. The latest revision being pending makes the id
`Presence::Empty`; blank stays `Presence::Present`. A later revision with a
value moves the id from empty to present. Template-driven empty, where a
template expects a variable that a worksheet has not said, is computed by
the reader, not stored (`infinite_db_reader::absence::expect`, with the
template pinned to a revision).

### D-050-42 — Denial and world validity

A claim may be a denial (`Claim::with_denied`): it asserts that its subject
has none, with its own provenance, and can be buried like any claim. The
latest revision being a denial makes the id `Presence::Denied`. A tombstone
or a pending claim cannot be a denial. `WorldValidity` gives when a claim
holds in the world, in Unix milliseconds; `to_ms` set means it has ended.
That is world time. Revisions and `valid_to` are ledger time, which says
when the ledger vouched for the claim. An ended claim is still present.

The claim codec has a version 2: version 1 followed by these fields. A
claim that uses none of them is still written as version 1, byte for byte.
The server wire keeps version 1 and adds presence tags 3 (empty) and 4
(denied); an older client reading one of those gets "unknown presence".
Merges carry the new fields from the donor claim.

### D-050-43 — Silence in calculations, and contested subjects

`SilentOr<bool>` follows Kleene logic: an answer that does not depend on
the silent input stays known, so `false AND silent` is false and
`true OR silent` is true. Aggregates name how they treat silence with
`SilencePolicy`: `Strict` (any silent input makes the result silent) or
`SkipSilent` (silent inputs are left out; no known input is silent).
`presence::aggregate` folds under a named policy; there is no default.
Contested is a reader lens: `infinite_db_reader::absence::contested` lists
subjects that a `Conflict` judgment pins, with those judgments.

### D-050-44 — Physical void, logical void, and exclusive slots

Void is space, never a ledger state. Physically, `OpenOptions::capacity_bytes`
gives a database an allotment for embedded targets; `None`, the default, is
unbounded and costs nothing. `Database::space` (and `InfiniteDb::space`)
returns a `SpaceReport`: allotted bytes, used bytes (every file under the
database directory) and `void()`, the allotted bytes that hold nothing yet.
Once used reaches allotted, `commit` and `sync_session_wal` fail with
`EngineError::CapacityFull` before anything is written; the commit is not
admitted. Compaction never frees space by dropping history (D-050-36), so a
full database needs a larger allotment or archival, not deletion.

Logically, void is the unclaimed part of a declared, bounded space. The
reader's `absence::void_ratio` gives the silent share of a list of slots; a
buried slot is not void.

A scope's `Allocation` is `Shared` (testimony, the default: collisions are
reported and both claims kept) or `Exclusive` (allocation: an id is a slot).
In an exclusive scope, a claim on an id that another session holds live is
refused with `EngineError::SlotOccupied` when it is asserted. The holder
may revise its own slot, and a tombstone always passes, so burying frees
the slot for another session. The check runs at assert time against the
live view, so two sessions that both assert into the same void slot before
either commits are still both admitted and reported as a collision.


### D-050-45 — Finished sessions fold out of the version vector

A version vector names only the sessions that were open when it was
captured, plus two folded fields: `folded_below`, the mint cursor at
capture, and `folded_ceiling`, the highest revision among folded sessions.
A non-global session below `folded_below` that the vector does not name is
*folded*: it is admitted in full (`get` returns `RevisionId::MAX`).

A session folds when it has finished: its last handle is closed or dropped
and no revision it allocated is still outstanding. A session that closes
with a revision outstanding waits in a small queue and folds on the next
mint or checkpoint after that revision is published or failed. Minting
inserts the new session's watermark and raises `folded_below` under one
lock, so no vector can ever see a minted, still-open session as folded.
Reopen folds every session found on disk. The global session never folds.

Cuts stay exact. A cut taken while a session was open names it with its
ceiling then, and keeps that entry after the session folds; a session
minted after the cut sits at or above the cut's `folded_below` and is not
admitted. So capturing, storing and comparing a vector, and each commit's
commit-log delta, cost the open sessions, not every session the database
has had. Memory for session watermarks follows the open sessions too, and
the failures of folded sessions keep their newest 64.

Encodings: a vector with nothing folded writes the original bytes (count,
then entries). A folded vector sets the count's high bit and writes
`folded_below` and `folded_ceiling` before the entries. Snapshots, the
index floor, the server wire, reader cursors and frame version pins all use
this one encoding, so old bytes still read. The commit log moves to v3
(`IDB_CMT4`): a delta entry of `RevisionId::MAX` removes a folded session
and a record may end with the new folded fields. Open converts v1 and v2
logs; a build from before folding refuses a v3 log rather than misreading
it.

A retention floor (`set_feed_floor`) given a folded vector is spelled out
against the claims it prunes: each folded session present gets a named
entry at its highest revision, so a cut can still be checked against each
pruned session.

Caveat: `merge_claims` imports claims under their original session ids. An
imported claim whose session id is already folded locally is admitted by
cuts taken before the import. Import into a fresh session id to keep older
cuts exact.

### D-050-46 — Indexes derive lazily, per shard, for the kinds the policy names

The ledger is the truth and the indexes are a cache derived from it, kept
in their own partition in memory. They change nothing on disk and are
rebuilt at open. So nothing requires a writer to wait for them.

**Lazy.** `commit` hands its batch to derivation and returns once the
shards have published it. It does not wait for any index. A read waits
instead, and only for its own cut: a live `incident` waits until every
batch submitted before it was called is applied, then reads. So a returned
commit is still visible to the next read on any thread (D-050-18), and a
writer that never reads the index never waits on it. The bound on each
derivation channel still applies backpressure when derivation falls far
behind.

**Per shard.** Incidence, the costly index, is split into one partition per
shard, routed by the claim's id with the shard function. Each partition
runs on its own thread and publishes snapshots tagged with a batch number.
One global worker numbers each batch, dispatches the partitions their
share first, then keeps the feed, the chart and judgments itself. A read
takes the newest dispatched batch number as its cut, waits until each
partition has applied what was sent to it, and reads from each partition
the snapshot at or below that number. So a batch split across partitions
is seen whole or not at all, never half. Each partition keeps its last 8
snapshots; a reader that finds its number evicted takes a new cut.

`incident(x)` now asks every partition and concatenates the rows, because
an edge names x from whichever shard holds the edge. That costs a fan-out
on read (p50 5 µs to 15 µs on HITOS) to buy parallel writes. Amended by
D-050-47: rows now route by node, and `incident(x)` reads one partition.

**Selective.** An edge's stored endpoints are already its forward index:
from a claim, its nodes are free. The reverse index, node to the claims
that name it, only matters for kinds someone walks backwards.
`OpenOptions::reverse_index` takes `ReverseIndex::All` (the default),
`Only(kinds)` or `Except(kinds)`. A kind left out gets no incidence rows.
`incident` with a kind filter that is left out returns
`EngineError::KindNotIndexed` rather than a silent empty answer;
`incident` with no kind filter returns rows from indexed kinds only, and
`Database::reverse_indexed(kind)` says which. A new revision of a claim
into a left-out kind still retires that claim's old rows, so an older
sealed cut sees them and a newer one does not.

The policy is not stored. Reopening under another policy rebuilds the
index under the new one. Changing it is a read-side decision, never a
migration.

### D-050-47 — Incidence rows route by the node they index

D-050-46 kept each claim's rows with the claim, so `incident(x)` had to ask
every partition. Now a row lives in the partition of the node it indexes:
every row naming x is in x's partition, and `incident(x)`, live or sealed,
reads and waits on that one partition only. The read cost no longer grows
with the partition count, and a read of x never waits for derivation of
other nodes.

A claim therefore goes to each partition one of its endpoints routes to.
Its revision list is kept in each of them, so each partition still decides
on its own whether a row is live. A later revision may point elsewhere, so
the global worker remembers, per claim id, the set of partitions any of its
revisions left rows in, and sends every later revision there too, as well
as to the partitions of its own endpoints. A partition that gets a revision
with no rows for it records only the revision, which retires its old rows
for live reads and keeps them for older cuts. A tombstone goes to that set
and adds none. That set is one `u64` per claim id that ever had rows, which
caps the partitions at 64 (`MAX_INDEX_PARTITIONS`).

A batch is still seen whole: the global worker numbers it, and a read takes
the newest number and reads its partition as of that number. Two reads of
different nodes are two cuts, as before; use `seal` for one repeatable cut.

The partition count is `OpenOptions::index_partitions`, chosen at every
open: zero (the default) means one per available CPU. It is not stored and
does not depend on `shard_count`, because the index is rebuilt at open
(D-050-46). Changing it changes no answer, only how derivation is spread.
A hub node's rows all sit in one partition, so a model with a few huge hubs
derives those hubs on one thread.

### D-050-48 — Shards split by one more bit

Routing is a suffix trie over the mixed id. A shard is a leaf
`(residue, depth)` and holds the ids with
`mix(id) mod (base << depth) == residue`, where `base` is the count from
D-050-29. Splitting a leaf gives `(residue, depth + 1)` and
`(residue + (base << depth), depth + 1)`. Every id outside the leaf routes
as before, so a split moves only the split shard's claims, and leaves may
sit at different depths.

`mix` is the hash `hash(id) % shard_count` always used (`Scheme::Legacy64`).
So `hash % base` is the depth-0 level of the trie, and every existing
database converts by writing one file, `meta/routing.bin`: the scheme, the
base, an epoch, and the leaves with their shard ids. A shard id names the
shard's files under `shards/`, and ids are never reused. Open writes
`routing.bin` when it is missing; no claim moves, and an unsplit database
stays format 6.

`Database::split_shard(path, options, shard)` splits a shard of a closed
database. It runs recovery, writes the parent's claims into two child
shards under fresh ids, writes format 7, then renames `routing.bin`. The
rename is the commit point. A crash before it leaves the old layout plus
files that no leaf names, which open ignores; a crash after it leaves the
parent's files unnamed. A 6 build refuses format 7, because its ids no
longer route by `hash % shard_count`. Session WALs and `commits.bin` name
no shard, so recovery and as-of reads are unchanged: recovery routes each
replayed claim with the router on disk.

Splitting while the database is open, and inheriting the parent's blocks
by reference instead of rewriting them, come later (design note:
splittable shards). `Legacy64` reads only the low bits of an id, so ids
whose low bits are all alike land in one shard; a full 128-bit mix for new
databases is planned.

### D-050-49 — Small commits pay for what they touch

A stream of one-claim commits from several sessions is a first-class way
to write. Three costs that did not depend on the commit's size now do.

**One round trip for one shard.** An intent whose claims all route to one
shard is held, flushed, published and seal-checked by one command to that
shard's I/O thread, instead of four. One shard's publish is one view swap,
so it needs no publish gate (D-050-21 already exempted it). A failed flush
publishes nothing; a seal that fails after the publish is reported through
`checkpoint_health`, as before.

**Queued commit records.** In embedded mode `commits.bin` is unsynced and
recovery rebuilds it from the WALs (D-050-23), so a commit no longer waits
for its record to be written. Records reach the log's worker in send
order, so a later `cut_for_revision`, `sync` or checkpoint sees them. A
failed queued append is picked up by the next checkpoint, which rebuilds
the log from the WALs, the same path a failed synchronous append took.

**Paced checkpoints.** A checkpoint fsyncs every shard and every live WAL
and holds the commit gate, so its cost grows with shards and sessions,
not with the commits it covers. A fixed count of 64 one-claim commits from
8 sessions spent most of the time checkpointing: 1.7k commits/s. With
`OpenOptions::checkpoint_overhead` (default `Some(0.05)`), a
count-triggered checkpoint waits until the time since the last one is at
least 20 times that one's measured cost, and still runs at 64 times the
count, which bounds WAL replay. The same probe then runs 11.6k commits/s.
`None` restores the count alone. Checkpoints on compact, close and
drop are not paced.
### D-050-50 — A session opened after a commit stamps after it

Every session has its own hybrid logical clock, and stamps order by
(physical ms, logical, session, sequence). Clocks shared nothing, so a
session opened after another session's commit could stamp *before* it:
inside one millisecond, where a fresh clock's logical counter starts at 0
while the older clock's had climbed, or when the older clock had received
a stamp ahead of the wall clock. "Latest" then picked the older claim. The
faster small commits of D-050-49 made the same-millisecond case common; it
showed up as a flaky reader test (`the_three_sources_agree_and_follow_revisions`).

The database now keeps the newest stamp any commit in this process has
published, and `open_session` hydrates the new session's clock past it
(`receive`). So commit happens-before open implies stamp order. Sessions
that are open at the same time still race, as before: concurrent writes
have no causal order and the stamp decides. The seed is per process; a
reopen starts from zero, which is safe while the wall clock moves forward
across the restart. (D-050-75 closes that gap and stamps above the newest
claim at every assert, not only when a session opens.)

### D-050-51 — Durable sealed blocks leave memory

Durable means disposable. Once a block is synced, renamed and its directory
synced, its decoded claims may leave memory: the file is the copy.
`OpenOptions::block_cache_bytes` bounds the decoded blocks the database
keeps, across every shard; past it the least recently used block goes, and
the next read of it decodes the file again. `None`, the default, keeps every
block decoded, as before. The budget is not stored.

**What a reader sees never changes.** A `SealedBlock` is a shared handle. A
read that decoded a block holds an `Arc` to it, so eviction drops only the
cache's own reference. Blocks are immutable, so a block read back is the
block that was evicted. Compaction pins every block it replaces in its
handle before deleting the file, so a view loaded before the compaction
keeps reading them; the memory goes when the last such view does. Open
rewrites a block that it trimmed of claims duplicated in a newer block, so
the file always holds what memory held.

**A missing file stops the read.** Reads of claims return values, not
`Result`s. If an evicted block's file can no longer be read, the read
panics, naming the block. Answering without it would report durable claims
as absent, which the absence vocabulary (D-050-38) forbids.

**No body is held twice.** Evicting blocks frees nothing if other maps keep
the bodies. The shard view's `latest` map (every live id's claim) is gone:
the latest is the last revision row. The feed index keeps
`(session, revision, id)` keys and resolves them through the shard views.
Revision rows carry the revision's tags, so tag reads and tag maintenance
read no body. Reads of many ids (`query`, `query_cut`, the feed,
`bootstrap`) gather their keys first and decode each block once.

**The index is the revision list.** Each revision row names its block
(D-ID2 amended). Seal moves the tail's rows to the new block in place, at a
cost of the sealed claims, not of the shard; only open and compaction
derive the shard maps from every claim. Compaction cuts its output at the
seal limit in `(id, revision)` order, so each block covers one id range and
the cache never has to hold a whole shard as one unit.

**Small sets stay small.** A tag key that names one claim (a step number, a
hash) holds its id inline, a few ids are a sorted slice, and only past 8 does
it become a persistent set. The persistent set allocated a 32-slot node,
about 1.2 KB, for its first id, which made the tag map the largest holder of
heap on the HITOS model. The `since_tombstone` and `revision_total` maps are
gone; both counts come from the revision list.

Open still decodes every block once, to derive the in-memory indexes. Until
indexes are stored on disk, memory at steady state is bounded only for
claim bodies, not for the per-revision rows and index entries.

### D-050-52 — A durability window: visible at once, durable within a bound

`OpenOptions::durability_window: Option<Duration>` (default `None`,
embedded mode only). With `Some(d)`, a commit writes its session-log group
without an fsync and publishes, so it is visible when `commit` returns. A
flusher thread fsyncs every written log within about `d`, so commits that
arrive close together share one flush per session: the group size follows
the load and the device instead of a constant. `Database::flush_durable`
waits for everything returned so far. `sync_session_wal` still means
durable: under a window it also flushes. A failed flush poisons the logs
that failed and is reported by `checkpoint_health`.

**What a crash keeps.** At most the commits of the last window are lost,
and what survives is always a prefix of commits in real-time order: never
a later commit without an earlier one it could have read, and never part
of a commit. Per-session logs are separate files that the kernel may write
back in any order, so durability is not "the bytes reached the disk". Each
flush ends by writing `meta/durability_cut.bin` atomically: the length of
every live session log, all taken at one instant (commits write their
group under a shared hold that the cut takes exclusively), plus the highest
session id minted by then. Recovery, before it reads a frame:

- cuts each listed log back to its length, and the log of any session
  minted after the cut back to empty; logs of sessions closed before the
  cut stay (closing a session with unflushed groups flushes first);
- drops each shard tail past the last checkpoint (or all of it, after a
  seal the checkpoint has not seen), because a tail may hold claims whose
  log group the cut dropped. Replay of the cut logs rebuilds it.

Sealed blocks are durable at once, so a seal flushes the window before it
writes a block. A checkpoint shrinks the logs and then writes a fresh cut.
Opening without a window applies a cut left by a windowed open, then
deletes it.

Measured (ifcbench `pct:1`, one claim per commit, 4 vCPU, 5 ms window):
1 session 4.0k to 8.3k claims/s, 4 sessions 12.1k to 21.0k, 8 sessions
14.0k to 18.9k. Batches of 1,000 are unchanged. Removing the log fsync
outright gave about the same numbers, so the window recovers nearly all of
the flush cost.

### D-050-53 — A shard splits while the database stays open

`Database::split_live(shard)` (embedded mode) splits a live shard into
two under new ids, with commits running. The router and the shard queues
now sit in one `Layout` that is swapped as a whole, and every operation
loads it once, so no operation mixes one router with another's shards.

1. **Copy, commits running.** The parent's sealed blocks are split into
   child blocks by the router's next bit, newest first so a claim a
   crashed compaction left twice is taken once. The children start and
   load those blocks. Seal and compact wait (they share a split gate), so
   no block is rewritten meanwhile.
2. **The rest, commits paused.** Under the commit gate: blocks the parent
   sealed during the copy and its unsealed tail go into the children's
   tails, oldest first, through the normal hold, flush (synced) and
   publish path. Then one checkpoint names the old shards and the
   children, which makes every published claim durable and gives each tail
   a floor on either side of the next step.
3. **Commit point.** `meta/routing.bin` is renamed (format 7). Then the
   layout swaps.

A crash before the rename keeps the old layout; the children's files are
unnamed. After it, the children are recovered from their blocks and
floors, and logs replay as usual. Open now removes shard files the router
does not name: a split's parent, or a child of a split that crashed. A
view taken before the split keeps reading the parent until it is dropped.
A feed stream resolves keys through the current layout.

Measured on 4 vCPU, splitting one of 8 shards while one session commits
one claim at a time: with 125,000 claims in the shard the split took
0.76 s and the longest commit waited 10.8 ms (p99 1.5 ms); with 25,000,
0.11 s and 7.2 ms. Loading the children inside the pause cost 420 ms at
125,000 claims, which is why they start before it.

### D-050-54 — A session per command costs one commit

SES opens one `WriteSession` per command (feedback F-1). F-11 made a
commit one WAL fsync, but only a long-lived session saw that: each
session per command also paid about 6.5 more fsyncs (7.7 per apply on
Linux, measured with strace). Three steps go:

1. **Session ids are leased.** `open_session` writes `counters.bin` once
   per `SESSION_ID_LEASE` (64) ids, naming the end of the lease, before
   the first id of the lease is returned. A crash skips the rest of the
   lease; those ids never held a claim and fold at reopen like any id
   below the cursor. Every other `counters.bin` write also names the
   lease end, so the file never falls behind a minted id. Near
   `u32::MAX` no lease is taken.
2. **A new WAL is not synced at create.** Its header is written without an
   fsync. The first group sync (`commit`, or a durability window's flush)
   fsyncs the file and then, once, `sessions/`, so a commit never outlives
   the directory entry of its log. A log shorter than its header was never
   synced, so recovery reads it as empty and gc drops it.
3. **Embedded mode writes no `.retire` markers.** Embedded recovery never
   read them (`gc_finished_logs` drops every finished log), yet a
   checkpoint wrote, synced, renamed and later deleted one per retired
   session. `Required` keeps them. The checkpoint's gc of finished logs
   unlinks them all and syncs `sessions/` once: their claims are durable
   on the shards, so an unlink lost to a crash leaves a log that recovery
   replays and drops again.

Measured with `examples/ses_feedback_bench` (4 vCPU Linux): a session
per apply went from 761 µs to 229-267 µs p50 and from 7.69 to 2.17
fsyncs per apply. The remaining extra fsync is the directory of the new
log, a no-op on Windows.

### D-050-55 — Shards share I/O threads; ingest streams within a budget

Phase 5 of the splittable-shards plan. Three pieces, each sized from the
device and the load rather than a constant.

1. **Shards share a pool of I/O threads.** A shard used to own a thread
   for life, so a split added a thread and a thousand shards would be a
   thousand threads. Now each shard is an actor (its queue, state and
   file) run by `IoPool`: a thread takes a ready shard, runs up to
   `TURN_BUDGET` (64) of its commands, and puts it back if more are
   queued. One thread runs a shard at a time, so its commands keep their
   order and nothing about a shard's state changes. A send marks the
   shard ready only if it was not already, so a busy shard costs one
   queue push per turn, not per command. `OpenOptions::io_threads`
   (default 0) means one per CPU but at least one per shard the database
   opened with, so a default open runs as before and later splits add
   shards, not threads. Not stored.
2. **`OpenOptions::memory_budget`.** `Some(b)` gives half of `b` to the
   block cache (unless `block_cache_bytes` names its own size) and a
   quarter to claims in flight in `Database::ingest`. The indexes are not
   counted: they hold most of a large load's memory and leave memory in
   Phase 6 (indexes as graph nodes). Not stored.
3. **`Database::ingest(claims, IngestOptions)`** takes any iterator, so
   the input is never whole in memory. The calling thread fills batches;
   any free lane (a thread with its own session) takes the next one.
   - *Backpressure:* bytes of claims handed out and not yet committed
     count against `in_flight_bytes` (default a quarter of
     `memory_budget`, else 256 MiB). The producer waits when they reach
     it, and a batch is sent early once it holds a fair share, so memory
     stays flat however large the input.
   - *Self-sized batches:* each commit's cost per claim, smoothed over
     recent commits, sets the next batch to as many claims as fit in
     `target_commit` (default 250 ms), within `1..=max_batch_claims`.
   - *Order:* revisions of one id commit in the order the iterator gave
     them. The producer keeps the ids of batches in flight; a claim whose
     id is among them waits until that batch commits.
   - *Failure:* each batch is one intent. If a lane fails, committed
     batches stay, nothing more is written, and the first error is
     returned.

Measured on HITOS (1.1M claims, 4 vCPU, 4 lanes): `target_commit` trades
speed for memory, because larger batches commit faster per claim but
derive more index work at once.

| `target_commit` | ingest | peak RSS | in flight |
| --- | --- | --- | --- |
| 50 ms | 23-28 s | 3.71 GiB | 9 MiB |
| 250 ms (default) | 20.3 s | 3.98 GiB | 47 MiB |
| 1 s | 14.3 s | 4.69 GiB | 72 MiB |

The same file through four writer sessions at a fixed 1,000 claims per
commit takes 20.7-23 s and peaks at 3.79 GiB with `--stream`.

### D-050-56 — Indexes are declared by claims in the graph

Phase 6, first slice. The ledger stays neutral: what gets indexed is
itself testimony, a claim of the reserved kind `index_recipe`, and the
rows it asks for are a cache derived from the ledger.

- **A recipe** (`IndexRecipe`, payload `IDXR` v1) names which tags get
  `(scope, tag, value) -> ids` rows and which kinds get reverse rows. Each
  is a `Select`: nothing, only these, or all. A later revision of the same
  id changes the recipe; a tombstone removes it. A payload that does not
  decode is refused at validation.
- **The plan** (`Database::index_plan()`) is the union of the live
  recipes. With no live recipe it indexes every tag, and reverse rows
  follow `OpenOptions::reverse_index`, exactly as before this decision.
  Once any recipe is live, only what some recipe names is indexed, and
  `reverse_index` no longer applies.
- **A commit that changes a recipe** settles the new plan before it
  returns: it takes the commit gate exclusively, recomputes the plan from
  every claim, and if it changed, switches every shard's tag filter and
  rebuilds the tag index from the revision rows (which carry each
  revision's tags, so no block is decoded), then rebuilds the incidence
  under the new reverse policy. In replicated (`Required`) mode commits do
  not take that gate, so the plan is settled at the next open. A failure
  after the commit is `CommittedWithError`.
- **Reads never change, only their speed.** Each shard view records the
  tag filter its rows were built under. `find_by_tag` on a tag that
  filter leaves out scans the shard's live revision rows and returns the
  same ids an index would. `incident` on a kind without reverse rows keeps
  returning `KindNotIndexed` (D-050-46).
- **Open** loads shards under the tag selection cached in
  `meta/index_plan.bin` (absent means all tags), then recomputes the plan
  from the ledger and corrects the cache if it was stale. The file is
  only a cache; deleting it costs one extra tag build at the next open.

Measured on HITOS (1.1M claims, 4 writers, `--stream`), declaring a tag
index for storey only and reverse rows for rooted IFC types only: see the
ifcbench RESULTS section "Declared indexes".

### D-050-57 — Plan changes build in the background; scope sets and charts are declared too

Phase 6, second slice. It amends D-050-56 in two ways.

- **A recipe commit returns at once.** It no longer rebuilds the indexes
  before it returns. A background worker (embedded mode) takes the commit
  gate only long enough to compute the new plan and snapshot each shard's
  view. Off the gate, it builds each shard's new maps in parallel. Each
  shard then installs them, replaying the ids written since the snapshot,
  so no commit is lost and none waits for the build. The global and
  partition index workers rebuild on helper threads and keep taking
  commands meanwhile, so writers never block on a full index queue.
  Replaced maps are freed off the shard threads.
- **The watermark.** `Database::index_status()` reports the generation
  declared (one per recipe change) and the generation built, plus any
  build error. `Database::wait_index_plan(timeout)` waits until they
  match, or returns `IndexLag`. Reads are correct before that point, only
  slower: whatever the current maps leave out is scanned.
- **Scope sets and the chart index are declared too.** Recipe version 2
  adds `scopes` (which `SpaceId`s keep a live-id set) and `charts` (which
  place containers keep a chart). A version 1 recipe reads as all scopes
  and all charts, so existing recipes keep today's behaviour. With no
  recipe at all, everything is indexed, as before.
- **Reads never change, only their speed.** `live_ids(scope)` and the
  other scope reads scan the shard's revision rows for an undeclared
  scope. The chart reads (`chart_cell`, `chart_box`, block order and
  judgments at a key) build a chart for an undeclared container from its
  place claims on the fly.
- **Open** caches the tag and scope selection in `meta/index_plan.bin`
  (the file now holds both; absent means all) and settles the plan
  synchronously, as in D-050-56. Replicated mode still settles the plan at
  the next open.

Measured on HITOS (1.1M claims, 4 writers): declaring a recipe after the
load returned in about 30 ms; the plan built in about 3.5 s while about
13,000 one-claim commits ran at a 135 µs median, the worst 0.3 s. See the
ifcbench RESULTS section "Background plan changes".

### D-050-58 — Incidence rows past a memory budget live in sorted run files

Phase 6, third slice. Each incidence partition keeps its newest rows in
memory. Once they pass a row budget, it sorts them by
`(node, kind, claim, revision)`, writes them to an immutable run file
under `index_runs/`, and forgets them.

- **Reads.** `incident` and `incident_sealed` read the rows in memory and
  in every run. A run keeps only a sparse fence in memory, the first node
  of every 64 rows, so finding a node's rows is a binary search plus one
  positioned read. Liveness still comes from the revision list each
  partition keeps in memory, so the answers are the same as when every row
  is held in memory, live and at a cut.
- **Merges.** After each spill, the newest two runs merge while the older
  one is at most twice the size of the newer. So a partition keeps about
  log2(rows / budget) runs. Merging keeps every row, because past cuts
  still read older revisions (D-050-36).
- **Crash safety.** Runs are derived data, rebuilt from the ledger at
  every open like the rest of the indexes. Open clears `index_runs/`, so a
  crash leaves nothing to trust or repair, and no run is fsynced. A run
  file is deleted when the last snapshot that can read it drops, after its
  handle closes, so Windows can delete it too.
- **Failure.** A spill that fails to write keeps its rows in memory and is
  counted in `Database::index_runs().failed_spills`. Reads are unaffected.
- **Budget.** `OpenOptions::index_memory_bytes`, split across the
  partitions at about 400 bytes a row held in memory. `None` uses an eighth
  of `memory_budget`, and keeps every row in memory when that is unset too,
  as before.
- **Not yet on disk:** each partition's per-claim revision list, and the
  global worker's feed, chart and judgments.

Measured on HITOS (1.1M claims, 2.2M rows, 4 writers, nothing declared):
peak RSS 3.78 to 2.93 GiB with a 64 MiB budget. Ingest got slightly
faster, and `incident` p50 went from 5 to 11 µs. See the ifcbench RESULTS
section "Incidence runs".

### D-050-59 — Claim format guards: one claim per key, no wrapping, one spelling

Phase 0 of the claim format audit (Dec 2026, findings CF1, CF2, CF4, CF6,
CF7, CF12). None of it changes the bytes the encoder writes; the golden
corpus in `tests/fixtures/claims_golden.txt` pins them.

1. **A key names one claim forever (CF1).** Before this, `merge_claims` could
   store two different claims under one `(id, revision)`; reopen without a
   seal then kept one and dropped the other. `merge_claims` now refuses a
   different claim under a stored key, or two under one key in a batch, with
   `EngineError::TwinRevision`, and writes nothing. A claim stored byte for
   byte already is skipped, so a re-sent import is a no-op. Imports serialize
   on an import gate for the check.
2. **Writer counters end instead of wrapping (CF2).** The session cursor stops
   at `u32::MAX - 1`; one more mint is `EngineError::IdSpaceExhausted`. A
   session that has issued `u32::MAX` sequences refuses the next stamp with
   `ClockSkewError::SequenceExhausted`. Wider writer ids are the v3 envelope's
   job.
3. **One spelling per claim (CF4).** Flag bytes must be 0 or 1
   (`ClaimCodecError::BadFlag`, also the `valid_to` flag that used to report
   `Truncated`), unknown provenance flags are refused, and a version 2 claim
   whose extension is all defaults is `NonCanonical`. The encoder never wrote
   any of these. Validation ties `session` to the revision's session
   (`ValidateError::SessionMismatch`) unless the revision is a legacy
   global-stream one, and three-way merge takes the winning revision's
   session.
4. **Lengths fit the format (CF6).** `validate::check_envelope` caps the
   payload at 1 GiB, kinds and roles at 64 KiB, reasons at 1 MiB, and
   endpoints and input pins at 2^20 (`ValidateError::TooLarge`). It runs in
   `validate_claim` and in `merge_claims`. The encoder no longer casts a
   length to `u32`; a field past `u32::MAX` panics instead of writing a
   wrong length.
5. **Labels compare as typed (CF7).** A kind or role must be Unicode NFC
   with no leading or trailing whitespace (`ValidateError::LabelNotNormalized`).
   Imports are not re-checked, so older data still merges.

### D-050-60 — The tag index and scope sets spill to sorted runs too

Phase 6, fourth slice. Each shard view holds its tag index
(`(scope, tag, value) → live ids`) and scope sets (live ids, and every id
ever written, per scope) in memory until they pass an entry budget. Then it
writes their entries, sorted by `(family, scope, tag, value, id)`, to an
immutable key run under `index_runs/` and empties the maps. A view keeps
its runs, oldest first, and a sparse fence of their keys.

- **An entry is a candidate, not a fact.** It was true when written. A read
  takes the ids in memory, adds each run's ids under the key, and keeps a
  run entry only if it still holds for the id's latest revision row: live,
  in that scope, and (for a tag) with that tag value. The revision rows stay
  in memory (they are the core's thin latest map), so the check is a map
  lookup. Ever-written entries never go stale. Duplicates are dropped. So
  the answers are the same as with everything in memory.
- **Merges drop stale entries.** After a spill, the newest two runs merge
  while the older one is at most twice the size of the newer, keeping only
  entries that still hold. An entry dropped this way can only become true
  again through a new revision, and that adds it to memory.
- **Everywhere maps are built.** Open (`publish_full`), a plan change
  (`PreparedIndex`, D-050-57) and each commit's publish all spill as they
  pass the budget, so a rebuild never holds every entry either. A seal and a
  live split carry the runs along with the maps.
- **Budget.** `OpenOptions::index_memory_bytes` now splits in half: one half
  for incidence rows (D-050-58), one for tag and scope entries, divided
  across the shards at about 160 bytes an entry. The default stays an eighth
  of `memory_budget`, and everything stays in memory when neither is set.
- **Crash safety** is the same as for incidence runs: scratch, rebuilt at
  open, never fsynced. A failed spill keeps its entries in memory.

Measured on HITOS (1.1M claims, nothing declared, 4 writers) with a 128 MiB
index budget: peak RSS 3.80 to 2.27 GiB, and ingest 20.1 to 18.1 s.
`find_by_tag` p50 went from 5 to 18 µs, and a whole-scope `live_ids` from
0.37 to 0.74 s. See the ifcbench RESULTS section "Tag and scope runs".

### D-050-61 — System kinds have one reserved namespace; kinds describe themselves; a claim may name one node

Phase 1 of the claim format audit (CF5, CF9, CF10). The claim bytes do not
change.

1. **`idb:` is the system namespace (CF5).** Each kind storage interprets
   (`SystemKind`: chart, place, judgment, error, frame, index_recipe,
   kind_definition) has a prefixed name, `idb:place`, that every database
   reads as that system kind. An unknown `idb:` kind is refused
   (`ValidateError::ReservedKind`), so a future system kind can never
   collide with user data. Other prefixes (`idb.reader:`) are ordinary.
2. **Bare names are opt-in per database (aj's choice).**
   `OpenOptions::system_kind_names` is `SystemKindNames::BareAndPrefixed`
   by default: `place` and `idb:place` are both the system kind, as every
   database was before. `PrefixedOnly` makes `place`, `chart` and the
   other bare names ordinary user kinds with no storage rules. The rule is
   chosen when the database is created and kept in `meta/system_kinds.bin`
   (written only for `PrefixedOnly`, so a default database is unchanged on
   disk); opening with a different rule is
   `StorageError::SystemKindNamesMismatch`. Validation, the chart and
   judgment indexes, frames, branch merges, recipes and error records all
   read the database's rule. Builders inside the database write the
   spelling it uses (`SystemKindNames::kind_for`): the bare name by default,
   so existing databases keep writing what they wrote. Free builders and
   helpers keep their old behaviour and gain `_named` variants
   (`IndexRecipe::claim_named`, `resolve_frame_named`,
   `judgments_by_subject_named`, `merge_ids_named`, the reader's
   `ChartView::from_claims_named` and `absence::contested_named`). Block
   layout sorts either spelling of `place` by key; that only orders claims
   inside a block.
3. **Kinds describe themselves (CF9).** An `idb:kind_definition` claim
   (`KindDefinitionClaim`) names a kind and records its payload encoding,
   description, owner, roles and directionality, so the database carries
   its own dictionary with history. Validation checks only that the payload
   is a definition; a definition is testimony, not a rule.
   `Database::kind_definitions()` returns the live ones by kind, newest
   first, keeping disagreements.
4. **A claim may name one node (CF10).** A generic claim with one endpoint
   is accepted: a statement about one node. A directed claim still needs a
   tail and a head. The same node may appear under several roles or twice
   under one. `ValidateError::TooFewEndpoints` is no longer raised.
5. **Tags are index keys.** A tag is one `u64` per id, by design: strings,
   lists and decimals go in the payload or in their own claims.

### D-050-62 — Claim codec version 3: typed extensions, one digest, replicas keep their writers apart

Phases 2 to 4 of the claim format audit (CF2, CF3, CF4, CF8, CF10, CF11).
Claims that use none of the new facets are written exactly as before
(versions 1 and 2), so existing databases and the golden corpus do not
change.

1. **Version 3 envelope (CF3).** A version 3 claim is the version 2 body
   and absence block, then a varint count and that many
   `(type varint, length varint, bytes)` extensions in strictly increasing
   type order. The core layout is frozen: new meaning arrives only as new
   extension types. An odd type is *critical*: a build that does not know
   it refuses the claim with `ClaimCodecError::TooNew(type)`, which says
   "written by a newer build", not "corrupt". An even type is optional: an
   older build keeps its bytes (`Claim::unknown_extensions`) and writes them
   back unchanged. Types so far: 1 world time (critical), 2 origin, 3
   endpoint pins (critical), 4 signatures.
2. **Format 8.** The first version 3 claim written marks the database
   format 8 (`meta/format_version.bin`) before the claim reaches the WAL, so
   a build that predates version 3 refuses to open it instead of
   quarantining blocks it cannot read. A database with no version 3 claim
   stays at 6 or 7.
3. **One spelling, one digest (CF4).** Decoding refuses every second
   spelling (`NonCanonical`): a count of zero, types out of order, a
   non-minimal varint, general world time that the 1970-millisecond form can
   say, or a pin past the last endpoint (`BadExtension`).
   `claim_codec::claim_digest` is blake3 of the canonical bytes: a content
   address for dedup, sync and signing. `signing_bytes` is the encoding
   with signatures removed.
4. **World time for any era (CF8).** `WorldTime { from, to }` of
   `WorldInstant { ms: i64, precision }`, with `TimePrecision` from
   millisecond to millennium. A span that `WorldValidity` can say exactly
   is stored as `WorldValidity`, so each claim has one spelling.
   `ValidateError::InvalidWorldTime` when it ends before it starts.
5. **Endpoint pins (CF10).** `Endpoint::with_pin(Some(revision))` points at
   one revision of a node ("approval of drawing rev 7"). Pins are part of a
   claim's facets in merges.
6. **Signatures (CF11).** `ClaimSignature { scheme, key, signature }` over
   `signing_bytes` of the claim's origin form (7). Storage keeps them and
   never checks them; at most 64, each part at most 64 KiB. A merge does
   not carry signatures or origin to the merged claim: it is a new
   statement.
7. **Replicas keep their writers apart (CF2, aj's choice "re-stamp
   imports, keep origin").** Each database has a random `ReplicaId`
   (`meta/replica_id.bin`, minted at first use). `Database::export_batch`
   packages claims with a writer table naming, for every session they
   mention, the replica and session that really wrote it.
   `Database::import_batch` maps each foreign writer to one local session
   (since D-050-65, one per import that brings new claims of it)
   it mints for that writer (kept in `meta/writers.bin`, saved before the
   claims), re-stamps every revision in the batch (the claim's own,
   `valid_to`, provenance, headstone, exhumation, pins) keeping time and
   sequence, and records `ClaimOrigin { origin, stamp }` on each claim. So
   a writer reached by two paths lands on one session, a re-sent claim is
   the same bytes and a no-op, a claim coming home gets its own stamp back,
   and a session the batch does not name is `EngineError::UnknownWriter`.
   `Database::origin_form` gives a claim back as its writer wrote it;
   `writer_of` names a session's true writer. Revisions stay 128 bits.
   `merge_claims` is unchanged: a trusted, same-numbering restore.

Deferred then, done in D-050-63: compact storage (CF6) and checking
signatures.

### D-050-63 — Signatures are checked; blocks are stored compressed

The two items D-050-62 deferred.

1. **Checking signatures (CF11).** `Database::sign_ed25519(claim, secret)`
   signs before the claim is asserted; `Database::verify_signatures`
   reports each signature as `Valid`, `Invalid`, `Malformed` or
   `UnknownScheme`. Storage still never refuses a claim over a signature:
   which keys count is the caller's policy.
2. **What a signature covers.** `Database::signing_bytes`: a domain
   prefix, then the canonical encoding of the claim with its own revision
   and session zeroed and no origin or signatures, then the replica id of
   every revision it points at. Every reference (`valid_to`, provenance,
   headstone, exhumation, pins) is given in its true writer's own session
   numbering. So the writer can sign before the database stamps the claim,
   an import's re-stamping (D-050-62 item 7) changes nothing signed, and a
   reference means the same revision on every replica. The same content
   under another revision of the same id verifies too: a signature vouches
   for what is said, and the ledger says when. `claim_codec::signing_bytes`
   (D-050-62) is replaced by `signature::signing_bytes`.
3. **Compressed blocks (CF6).** Measured on HITOS (1.1 M claims,
   175 B/claim canonical): the fixed-width fields are 56% of the bytes, but
   most of that is random 128-bit ids and endpoint nodes, which nothing
   shrinks. Packing the claim itself (varints, a kind dictionary) was
   estimated at 1.71x and would give each claim a second spelling, against
   item 3 of D-050-62. Compressing each 16 KiB block page with LZ4 gives
   1.87x without touching a claim byte. So the canonical claim stays fixed
   width (easy to read by hand in 2080, one spelling, one digest) and
   storage compresses. Block format 7 (`IDB_BLK7`) stores the same records
   in LZ4 pages; a point read still decodes one page. HITOS: blocks
   198 MiB to 122 MiB, load time unchanged, a cold page fetch p50 167 to
   173 us.
4. **Format 9.** A database whose blocks may be compressed is format 9.
   New databases start there (`OpenOptions::block_compression = None`). An
   existing database stays as it is unless opened with `Some(true)`, which
   moves it to 9, after which new and rewritten blocks compress and old
   plain blocks still read. `Some(false)` creates a plain database. Once at
   9 a database keeps compressing. Builds before this one refuse format 9.

### D-050-64 — A cut is a bookmark, not a checkpoint

SES feedback F-14, F-15 and F-16. Nothing on disk changes.

1. **A seal does not checkpoint (F-16).** `seal_vector` called `checkpoint`
   from 0.5.2 on, so taking a cut cost an fsync per shard and held commits
   back. No read needs it. What a cut covers is durable before it is visible
   (D-050-23), and a sealed index read waits for the indexes itself. Under a
   durability window (D-050-52) a cut can name commits a crash would lose:
   call `flush_durable` first if the cut has to outlive one. `ReadTxn::cut`
   returns the cut at once and cannot fail.
2. **A captured vector is one instant.** A commit's revisions used to become
   stable one by one, so a vector captured meanwhile admitted part of the
   commit. They now become stable under one lock. The vector also reads its
   sessions' ceilings one after another, so it could hold a commit and miss
   one that returned before that commit began. A capture that a commit
   overlaps now starts over. So D-050-21 holds for cuts as it does for
   `live_view`: a commit is in a cut whole or not at all.
3. **A feed stream names its place (F-15).** `FeedStream::cursor` covers what
   was subscribed from plus exactly what has been handed out. The stream
   holds keys and reads claims a chunk at a time, so a page of a long
   backlog does not read all of it. The feed is ordered by session, so
   midway a cursor is a place in the feed and can fall inside a commit; with
   `remaining() == 0` it covers whole commits. Sessions the catch-up has
   finished are written folded (D-050-45), so a cursor does not grow with
   the sessions it passed. A stream whose indexes do not catch up in time
   stays where it is.
4. **The last commit of a scope (F-14).** `last_commit(scope)` is the commit
   that last wrote a claim in the scope or moved an id out of it: session,
   last revision and cut. Equal values mean an unchanged scope. The vector
   alone would not do: `merge_claims` can add to a finished session, which
   every vector already admits in full. It is worked out at open from the claims
   and `commits.bin`, and is the same value after a clean reopen. After a
   crash, or for claims older than the commit log, it can differ with no
   change, never the reverse.
5. **Commit order is one order.** Taking a commit's vector, queueing its
   `commits.bin` record and updating the scope map happen under one short
   lock (`commit_order`), so the newest record's vector covers every earlier
   one. Like the stamp floor it is shared by all writers. It is held for
   no file write; replicated mode waits for its commit log fsync outside it.

Importing twice from one writer broke items 2 and 3 until D-050-65.

### D-050-65 — An import never adds to a finished session

Replaces "one local session per writer" in D-050-62 item 7.

1. **The gap.** An import put each foreign writer in one local session and
   folded it. A folded session is admitted in full by every later cut
   (D-050-45), so a second import from that writer added claims to cuts
   already taken, and a feed cursor from between the two skipped them. The
   session also folded before its claims were published, so a cut taken
   during any import could admit part of it and later the rest.
2. **A fresh session per import.** `import_batch` mints a local session for
   every writer it brings *new* claims of. Those sessions stay open until
   everything is published, then fold in one step, so a cut holds a whole
   import or none of it. Keeping one session per writer open with a ceiling
   instead would fail when an older claim arrives after a newer one, and
   would name every foreign writer in every vector for good.
3. **Claims are recognised by their true revision.** An incoming claim is
   matched against stored claims of its id by writer and the writer's own
   numbering, and compared in that form. A re-sent claim is skipped
   whichever import or path brought it; a different one is `TwinRevision`.
   This replica's own claim is skipped when it is here, and when it is not
   (a restored backup) it arrives like any other new claim.
4. **References.** A pin, headstone or exhumation is stamped with the
   revision its target has here. When the target is not here yet, the
   reference names the writer's first local session, and the target later
   lands in another. `Database::locate_revision(node, revision)` finds it;
   comparing the revisions does not. `valid_to` stays in the claim's own
   session when it is the same writer's, and other bounds (`as_of`) name
   the writer's first.
5. **On disk.** `meta/writers.bin` may list a writer more than once, and is
   then version 2; older builds open the database but report that file as
   corrupt on an import or export. Until a writer is imported twice the file
   is unchanged. Claims an earlier build imported stay where they are.

`merge_claims` keeps session numbers as they are and so keeps the gap: it is
for restoring a ledger.

### D-050-66 — A merge applies what the branch wrote and nothing else

SES feedback F-18. Amends D-050-35.

1. **The gap.** A merge compared every id of three whole maps. An id the
   branch never wrote was missing from its side, which read as a delete, and
   an id main had buried was missing from main's side, which read as never
   written. Merging a branch with no edits brought back what main had
   deleted and reported conflicts on ids only main had edited.
2. **Only the branch's ids.** `merge_branch` looks at the ids the branch
   wrote. Each side is the id's latest revision, tombstones included.
3. **A delete is a value.** A buried id and one never written both say
   nothing, so a delete on both sides agrees. A delete on one side and a
   change on the other is a conflict.
4. **Nothing is lost.** A side is taken whole, tags and provenance included;
   earlier merges dropped the tags. A place's position and the rest of it
   still merge apart.
5. **A claim that would not change main is not written**, so merging twice
   writes nothing the second time.

### D-050-67 — A ledger says when it does not know a commit

SES feedback F-17.

1. **What happened.** 0.5.0 had no `commits.bin`. A ledger written by it and
   opened by a later build has claims no commit record covers, and
   `cut_for_revision` failed on them as it does on a wrong revision.
   `EngineError::CommitNotRecorded` now names that case.
2. **A lost log is an error.** The checkpoint says how long `commits.bin`
   was. If the file is gone, open fails instead of starting an empty one.
   `Database::repair_commit_log` rebuilds what the claims still show, and is
   only run by hand.
3. **Recording past commits is the application's call.** Claims do not say
   where one commit ended. `unrecorded_claims` lists what no record covers,
   `guess_commit_spans(gap)` proposes commits from the pauses between
   revisions, and `record_past_commits` writes the spans the application
   confirms. They go before the recorded ones and are listed by
   `reconstructed_commits`, so a guess never passes for a record.
4. **A rebuilt log covers what came before it.** Rebuilt vectors now admit
   sessions older than the log; 0.6.x left them out of every rebuilt cut.
5. **Fixtures.** `tests/fixtures/ledgers` holds a ledger each published
   version wrote. Add one per release and never regenerate an old one.

### D-050-68 — The note of a commit is a claim in it

SES feedback F-20.

1. **Who and why.** `commit_with(session, note)` writes one more claim,
   `idb:commit_note`, in the same commit: published, replicated and
   recovered with it or not at all. The commit log's format is unchanged.
2. **Shape.** Up to 1,024 opaque bytes, at most one `cause` endpoint, in the
   scope `NOTE_SCOPE`. The engine does not read the bytes.
3. **Its id follows from replica, session and first revision**, so a commit
   retried after an unclear error has the same note, not a second one.
4. **Cause.** `commits_caused_by(node)` reads the reverse index, so a
   program that crashed between two steps can ask whether the second ran.
5. **Cost.** One more claim a commit and no more fsyncs.

### D-050-69 — Narrow reads: a filtered feed and a revision by tag

SES feedback F-21 and F-23.

1. **`subscribe_where(cursor, filter)`** hands out revisions in the named
   scopes and kinds. A revision also passes when the one it replaced did, so
   a reader learns that an id left its scope.
2. **The cursor covers what was skipped.** Filtered and whole streams share
   cursors. A filter reads rows, not claim bodies.
3. **`revision_where(id, tag, value, view)`** finds the latest revision that
   carried a tag value from the revision rows and decodes only the answer.
   `history_rev` walks back a claim at a time. Both stop at the last burial.

### D-050-70 — Ledgers can share threads and one cache

SES feedback F-22.

1. **The gap.** Each open database ran two threads per CPU or more. A
   hundred idle ledgers on four CPUs were 1,400 threads.
2. **`EngineRuntime`**, passed in `OpenOptions::runtime`, holds the shard I/O
   threads, the index threads, the log threads and, if given a budget, the
   block cache. Without one a database starts a private runtime with the
   threads it had before.
3. **Workers are tasks.** An index worker or a commit log is run by one
   thread at a time and takes its commands in order, so D-050-46, D-050-47
   and D-050-49 hold as they were.
4. **No worker waits for another on a pool thread.** The global index worker
   feeds the partitions. When a partition's queue is full it takes no
   command and lets others run, so one thread is enough for any number.
   Large rebuilds still use helper threads while they run.
5. **One budget, least recently used first.** A busy ledger pushes an idle
   one's pages out. Closing a database drops its pages at once.
6. **What it does not share.** Indexes, tails and revision rows stay in each
   database, and they are most of a small ledger's memory: about 3.5 MB at
   1,000 claims. To get that back, close the ledger; opening it again took
   about 8 ms.

### D-050-71 — A branch reads like a cut

SES feedback F-19.

1. **`ReadView::Branch(&BranchView)`** is the fork's cut of main with the
   branch's claims on top. An id the branch wrote reads as the branch left
   it, whatever its revision; any other reads as main had it at the fork.
   Every `InfiniteDb` read that takes a `ReadView` takes one. A view is fixed
   when taken. Frames, `presence` and the reader's cut sources still take a
   `SealedCut`.
2. **`BranchSession`** validates claims as a write to main does and gives
   them revisions of a session of its own. They never enter a shard, the
   feed, the commit log or a version vector.
3. **The overlay is a log.** `branches/{id}.ovl` starts with `IDB_OVL2`, then
   one frame per commit: length, 16 bytes of blake3, payload. A torn last
   frame is a commit that never returned and is written over. Damage with a
   good frame after it fails the open. Older overlays are read, and rewritten
   as a log by the next append.
4. **Pins move with a merge.** Main gives merged claims new revisions. A
   reference to a branch revision is pointed at the one it became, and the
   log records that, so a second merge sees no difference. A claim whose pin
   has nowhere to go (its target was superseded on the branch, or is in
   conflict) is reported as a conflict under every strategy.
5. **`drop_branch`** removes the branch and its log. The registry records the
   next id, so a dropped branch's id does not name another one later.
6. `ReadView` is `#[non_exhaustive]`.

### D-050-72 — A long history or a wide claim costs one write

Found by the stress probes of 2026-12-24.

1. **A collision shares the history.** `CollisionEvaluation` listed every
   earlier revision of an id, copied for every claim of the commit, so n
   edits of one id cost n². It now holds the id's stored history, which it
   shares, and `revisions()` and `sessions()` walk it when called. What they
   answer is unchanged.
2. **Revision rows are searched, not scanned.** They are in stamp order.
   Sealing looks up every revision it moves; for a hot id each lookup was a
   scan, and one seal of 65,536 revisions stalled commits for seconds. A
   claim committed after a newer stamp is inserted in place, without sorting
   the history again.
3. **The reverse index keeps no list of a claim's nodes.** Only a test used
   it, and building it scanned the list once per endpoint.
4. The chart's claim lists per key are sets, so moving a place costs the same
   whatever its history and however many places share a cell.

### D-050-73 — Indexes agree with the latest revision

"Latest" is the newest stamp (D-050-33). The reverse index and the chart took
the last revision to arrive instead, so a commit with an older stamp that
landed second moved an edge or a place back for `incident`, `chart_cell` and
`chart_box`, until the next open rebuilt them. Both now file revisions by
stamp. An index partition is sent only the ids it has rows for, so a late
commit that reaches a new partition brings along the revisions that are newer
than it, whatever their kind.

A container's chart sees only the place claims of that container. A place
that moved to another container, or an id that became another kind, stayed in
the first one's chart. Chart reads now check each hit against the id's latest
revision at the view, and drop it if that is a tombstone, another kind or
another container.

### D-050-74 — A failed seal keeps the tail

A seal emptied the tail before it wrote the block. On a full disk the block
was not written, the claims stayed in the log only, and the next seal that
worked cleared that log: saved claims were gone for good. The tail now keeps
its claims until the block is durable, and the log is cleared after that.
D-050-80 says how it keeps what the block does not hold.
A commit does not retry a failed seal for one second; an explicit one always
tries.

### D-050-75 — Clocks stamp above what the database holds

Extends D-050-50. "Latest" is the newest stamp, so an edit stamped below a
visible claim commits and is never seen. That followed a computer clock that
was ahead for a while: the process that saw it refused to stamp
(`PoisonedPhysical`), and after a restart edits stayed hidden until real time
caught up.

A database keeps the time of its newest claim (`StampFloor`), read back at
open and raised before a commit is visible. Every session and branch clock
stamps above it, at each stamp and not only when the session opens. Stamps
then run ahead of the wall until it catches up. A clock is refused only when
it is ahead of both the wall and the floor, which takes a `receive` of a
stamp the database does not hold. Claims stamped before the other commit
still lose to it, and `superseded` still says so (M8).

### D-050-76 — Tail logs and state files have checksums

A tail log record that still decoded was taken as true, whatever had happened
to its bytes. Sealed blocks, session logs and `commits.bin` had checksums;
tail logs did not.

1. **Format 10.** Each tail log record ends in `blake3[..8]` over its length
   and claim, in a file with its own magic. `counters.bin`,
   `branches/registry.bin`, `meta/writers.bin`, `meta/replica_id.bin`,
   `meta/system_kinds.bin` and snapshots end in a checksum and a tag.
2. **New databases start there.** An existing one stays as it is, so older
   builds can still open it, until it is opened with
   `OpenOptions::log_checksums = Some(true)`. That rewrites its logs once.
   `meta/checksums.pending` marks the rewrite, so a crash in the middle
   resumes it. Format 10 includes 9: new blocks are compressed.
3. **Damage above the checkpoint is replayed.** The session logs still hold
   those claims. Damage below it refuses the open, as before.
4. **Repair is explicit.** `Database::repair_shard_logs` copies a damaged log
   aside, keeps every record that passes, and names the byte ranges it lost.

A branch's log already had checksums, but its last frame is dropped without a
word when it is damaged, because it looks like a commit that never returned.
D-050-86 reports it.

### D-050-77 — Finished session logs are deleted outside the commit gate

A checkpoint read and deleted the log of every session closed since the last
one while it held the commit gate. With a session per commit that stopped all
writers for 0.3 to 1.0 s. A checkpoint now only moves the ids of closed
sessions to a queue; each commit deletes at most two of those logs, and an
explicit `checkpoint` deletes them all. A crash leaves the rest to recovery,
which finds their claims on the shards. A log that cannot be read is kept.

### D-050-78 — The server checks grants on reads

Grants were checked on writes only, so on a shared database any connection
could read any scope.

1. A connection reads the scopes it has a grant for, at any level. Other
   claims are left out of `Fetch`, `Incident`, `ChartCell`, `ChartBox` and
   `Subscribe`, and are `Silent` to `Presence`: an answer does not say that
   there is something to hide. `IterateKind` and `Fork` name scopes, so they
   answer `Unauthorized`.
2. A write must also be allowed on the scope of the claim it replaces. A
   claim in one's own scope could replace anyone's by using its id.
3. A merge needs write access to everything the branch wrote.

A server bound with no grants and no tokens now answers reads with nothing.

### D-050-79 — One frame, one write

The length and the payload of a frame went out in two writes. The second
waited for the peer to acknowledge the first, which it delays by about 40 ms.
Frames are now one write, and sockets set `TCP_NODELAY`.

### D-050-80 — A full tail is sealed behind the commits

A tail past its limits was written to its block on the shard's I/O thread,
inside the commit that filled it. Ids spread evenly, so every shard fills at
the same moment. Under one busy writer all I/O threads then wrote blocks for
over a second, and every commit, and every read that needs all shards at once,
waited.

1. **Freeze, write, adopt.** The I/O thread sets the full tail aside and goes
   on with a new one. A seal thread writes the block and builds the revision
   rows that name it. The I/O thread then swaps them in, adds what was
   committed meanwhile, and replaces the log with one that holds only that.
   Its share of the work is the new claims, not the block. A runtime has half
   as many seal threads as I/O threads, at least one.
2. **A failed seal** puts the frozen claims back. The log never dropped them
   (D-050-74). The next commit to that shard reports the failure in
   `checkpoint_health`. The log is now replaced by a rename, so it no longer
   has to be written back after it was cleared.
3. **No checkpoint during a seal.** A checkpoint records log lengths and drops
   the session logs. If a block were adopted after it, the log would be
   shorter than recorded, and recovery would have nothing to rebuild it from.
   So a shard finishes its seal before it answers a checkpoint. A checkpoint
   that a commit count triggers waits for a commit after the seals are done,
   and no new seal starts before it has run. An explicit one waits.
4. **A bound.** When the new tail is four times past the limits, commits to
   that shard wait for the block.
5. **`Database::seal` is as before:** everything is in blocks when it returns.

A checkpoint also syncs all tail logs at once, and skips those with nothing new.

### D-050-81 — Requests take turns by tenant

The server ran requests in the order they came, so one client with many
connections took every thread. Requests now queue per tenant, and tenants take
turns. A tenant is every connection whose token opens the same spaces; without
tokens, each connection is one. `Commit`, `SealCut`, `Fork` and `Merge` wait
for the disk or the indexes, so they leave one thread to other requests. With a
single executor thread there is none to leave.

This shares threads, not the disk or memory. D-050-82 shares the connections.

### D-050-82 — Connections are shared by client

`max_connections` was first come, first served, so one client that opened that
many connections and said nothing kept everyone else out.

1. A client is the token a connection gave in `Hello`. Before that, and on a
   server without tokens, it is the address (an IPv6 /64 is one address).
2. One client may use every slot while nobody else wants one. When a new
   connection finds none free, the client that holds the most gives up the
   connection that has been idle longest. A request that runs is never cut.
3. On a server with tokens, connections that have not given one hold at most
   an eighth of the slots against those that have.

A connection closed this way sees the end of the stream and can connect again.

### D-050-83 — What a claim costs in memory

A link took about 2.3 KB of memory for some 200 bytes of content. Most of it
was the same facts kept again by each index, in maps made for far larger
values. Every number, id and answer is as before; only the layout changed.

1. `Kind` and `Role` are one pointer to a shared text. `TagSet` is a small
   sorted list until it has more than 32 tags.
2. A revision row is 56 bytes. A list of rows is empty, one short block, or a
   tree, by its length.
3. The maps are ordered trees. The hash tries they replace kept most of their
   nodes nearly empty.
4. The incidence index keeps one row per end. The revisions of a claim are kept
   apart only when there is more than one.
5. A shard keeps the ids that left a scope, not a second list of those in it.

`memory_budget` bounds the decoded blocks and the indexes that can go to disk.
The revision rows stay in memory, so it is still not a cap on the total.

### D-050-84 — An edge, a cell and a history are each read once

Three costs grew with the square of the data.

1. **`traverse` and `is_acyclic`** read an edge again from each of its ends, so
   an edge over n nodes cost n². Each side of an edge is now read once.
2. **The chart's trie** split a cell only where all its keys differed at one
   depth, and shorter keys piled up in the parent. A cell now splits at the
   first bit its keys differ in, into those too short to have it, those with 0
   and those with 1. Order of arrival does not matter.
3. **Histories that arrive out of order**, as they do when a ledger is opened,
   were inserted in the middle of a long list. They go to a tree beside it.

### D-050-85 — What a commit does not wait for

Three costs that some commit, or the whole process, paid for others.

1. **A finished log is read in parts.** After a checkpoint, each commit deletes
   a few covered session logs. It first reads each to the end, to keep one that
   cannot be read or that has claims after its last commit. The log of a large
   load took half a second. A commit now reads 64 KB and twice what it wrote
   itself, and the next one reads on.
2. **Seals pause before a checkpoint looks for one.** A seal could start between
   the look and the checkpoint, which then waited for the block with all
   commits behind it. A shard also says that it seals before it looks at the
   pause, so one of the two sees the other. Of several commits that reach the
   count at once, one runs the checkpoint.
3. **Closing a database ends its shard I/O threads.** Each held the pool that was
   to end it, so none ended.

### D-050-86 — A branch log that ends badly says so

A frame that failed its checksum at the end of `branches/{id}.ovl`, or ran past
the end, was dropped without a word. That is right for a commit a crash
interrupted. It also hid a commit that returned and was damaged later, and a
damaged length in the middle of a log hid every commit after it.

1. **At the end, it is reported.** `Database::torn_branch_logs` names the branch,
   the byte and the reason. The bytes cannot always tell a crash from damage, so
   both are reported, as `torn_session_wals` does.
2. **Nothing is thrown away.** Opening does not change the log, so it is
   reported again at the next open. The first commit on the branch copies the
   log to `{id}.ovl.damaged{n}` before it writes over the end. Dropping the
   branch deletes the copies.
3. **Before a whole commit, it is refused.** Commits are synced in order, so one
   that never returned has nothing after it. After a bad frame the rest of the
   log is searched for a whole one, because the damaged part can be the length.

A log cut exactly between two commits still reads as a shorter log.

### D-050-87 — Open reads each block file once, on every core

An open read and decoded every block twice, one shard at a time: once to learn
which claims are sealed, and again to build the shards. Then one thread sorted
all claims to rebuild the indexes, and lists grew by a copy for each row.

1. **One read.** Recovery decodes the blocks and hands them, with their revision
   rows, to the shards. With a bounded cache a block's claims go to the cache as
   soon as it is read, so an open holds no more decoded blocks than it has
   threads.
2. **Every core.** Block files, shard logs, shard views and index rows are worked
   on side by side. `io_threads`, or the shared runtime's, is the limit for the
   first three, `index_partitions` for the last.
3. **Repeats are looked for where they can be.** A crash can leave a claim in two
   blocks, or in a block and a log. Both copies have one revision, so only
   revisions that two blocks cover, or a block and the log, are compared.
4. **Lists are made whole.** Index rows are sorted first and each list is made
   once, at its length.

Files, answers and the rules of recovery are as before. An open still reads
every claim, so its time grows with the ledger.

### D-050-88 — A sealed block's index rows can be saved beside it

An open is still as long as the ledger, because every index is made again from
the claims. A sealed block never changes, so the rows made from it can be kept.

`OpenOptions::saved_catalogue` turns this on; it is off by default.

1. **Derived, never trusted alone.** A catalogue file (`.cat`, beside the
   `.blk`) names its block by number, length and checksum, or by the block's
   random header when encrypted. If it is missing, damaged or of another block,
   the open reads that shard's blocks and writes what is missing. If a page of
   it fails later, the block gives the same rows. Losing one loses nothing, and
   the option can be turned on and off at any open.
2. **Every index, or none.** It holds the rows of the revisions, tags, scopes,
   nodes, feed, and each scope's last change, and names the places, judgments
   and index recipes, whose claims an open still reads. One index that needed
   every claim would keep the open as long as before. All kinds and tags are in
   it; the recipes choose at the read.
3. **Read by the piece.** Rows sit in key order in 16 KiB pages, compressed,
   each with a checksum, or sealed when the database is encrypted. An open reads
   a footer and a summary; a lookup reads a table's page index and a filter
   once, then a page of each block that may have the key.
4. **What is on disk never changes; memory has the last word.** The blocks found
   at the open are the base. The first write to an id of the base brings its
   whole history to memory, in the shard's view and in the node index. After
   that the base is not asked about that id. So nothing on disk has to be marked
   as out of date.
5. **All blocks of a shard, or the old way.** A block gets its catalogue once
   nothing else holds its claims: after its seal, or after compaction deleted
   the blocks it replaced. A crash in compaction leaves a block without one, and
   that shard's blocks are then read and compared as before.
6. **The logs are still read.** An open costs what the logs hold, at most about
   a block a shard. A close moves a longer log, left by a burst of writes, into
   blocks first.

What it gives up. Damage inside a block is found when the page is read and not
at the open. That read stops, as it does for an evicted block, and deletes the
block's catalogue, so the next open reads the block and sets it aside. A
write to an id whose earlier claims cannot be read is refused. An open that needs a damaged page itself does so at once. The files take about twice the
bytes of the blocks they are of. A lookup costs a page or two that is not in
memory. Compaction makes the indexes again.

The stress test's model checker turns the option on and off at random opens.
`INFINITE_DB_TEST_CATALOGUE=1` with the feature `fault-injection` runs the test
suite with it on, and `tests/saved_catalogue.rs` covers what is only here.

### D-050-90 — A database can be encrypted, under a key it does not hold

Whoever could read the files, a disk or a backup could read every claim, and
history is never dropped, so nothing could be made unreadable later.

1. **Three keys.** A master key locks a random data key, and the data key gives
   each file its own. The master key is reached through `KeyProvider`, so a key
   service, a file or memory can hold it. The locked data keys are in
   `meta/keys.bin`, with a copy in `meta/keys.bak`. No key is ever a claim.
2. **The key comes first.** Recovery cuts a log at its first unreadable record.
   Under a wrong key all are, so an open that went ahead would empty the logs.
   An open checks the key before it reads another file, and an error there
   changes nothing.
3. **New databases only.** An encrypted database is format 11, which older
   builds refuse. An existing one is not encrypted in place: the disk could keep
   the old plain bytes, and a crash halfway would leave some of each.
   `copy_database` makes an encrypted copy (D-050-92).
4. **Keys can change.** A new master key locks the data keys again and touches
   no other file. A new data key is used for files written from then on. An
   optional recovery key is a public key: the database can lock with it, and
   only the holder of its secret half can unlock.
5. **Erasing by key.** Destroy the master key and the recovery secret and every
   copy is unreadable. Backups made under an earlier master key need that one
   destroyed as well.

It protects files at rest. It does not protect against someone inside the
running process, and it does nothing for network traffic.

### D-050-91 — Encrypted files are written in pieces that stand alone

1. **After compression, by the piece.** A log has a piece per record and a block
   one per page, so a lookup decrypts only the page it needs.
2. **Bound to its place.** AES-256-GCM checks each piece, its offset, its file's
   name and the file's header. A piece or a file moved elsewhere does not open.
   The check stands in for the plain formats' checksums.
3. **Nonces are random.** A log is cut and written again after a crash, and a
   backup goes on from an older state. A counter could then repeat, which breaks
   this cipher.
4. **A record's length has a check of its own.** After damage, recovery looks for
   whole records at every byte. The keyed check answers without decrypting.
5. **Local index runs are encrypted too,** with a key kept only in memory. They
   are made again at each open.

A whole file, or the end of a log, put back to an earlier state of itself is not
noticed. A shard log whose first 48 bytes are damaged cannot be repaired from
itself, since they hold what its key is made from. File names, sizes and times
stay visible.

`INFINITE_DB_TEST_ENCRYPTION=1` with the feature `fault-injection` runs the test
suite on encrypted databases; `scripts/check.sh` does so.

### D-050-92 — A database is encrypted by copying it

`copy_database` turns a plain database into an encrypted one, moves an encrypted
one to new keys, and takes encryption away.

1. **File by file.** Each file goes through the database's own reader and writer,
   so sessions, revisions, commits, branches, snapshots and block numbers stay
   what they were. Each is read back and compared. Older formats come out as
   format 10 or 11.
2. **Compared at the end.** Both are opened, and every revision, every commit and
   everything on every branch must agree.
3. **Whole or not there.** The copy is built as `{to}.partial` and takes its name
   when it is complete.
4. **Nothing is lost in silence.** A block or session log that cannot be read, or
   a file this build does not know, stops the copy. The unreadable end of a
   branch log is left out and reported, as an open does.
5. **The old database is opened once and closed,** which finishes what a crash
   left, so that no session log has to be translated.

The copy is the same replica as the original, so only one of the two may be
written from then on. Deleting the original does not wipe the disk under it.

### D-050-93 — An address is not an order

A revision's stamp says when a claim was made and, in its session number,
where this ledger keeps it. An import gives claims sessions of this ledger's
own (D-050-62, D-050-65), so the number is private. Where two times were equal
it still decided which claim was the latest. Two ledgers with the same claims
then showed different values, or a record on one and none on the other, and
exchanging everything again changed nothing. One claim from a computer whose
clock is ahead makes such ties common, because every ledger that holds it
stamps right above it (D-050-75).

1. **The rule.** What a ledger says about a record follows from the claims it
   holds, and from nothing that is its own: not a local session number, nor the
   order the claims came in.
2. **The order.** `ClaimOrder` goes by time and counter. Where those are equal,
   the true writer decides: its replica id, then its own session, then the
   sequence. Every ledger stores all three. `Database::claim_order` gives it.
3. **Any choice is safe.** A writer stamps above everything it has seen, so
   revisions that tie were made without knowledge of each other. The tie rule
   does not say which is right, only that all ledgers say the same.
4. **Where it holds.** The latest revision, burial, `superseded`, history
   order, live lists, tags, links, charts, judgments, frames and notes, live
   and at a cut. Judgments now go by stamp as well; they took the last one to
   arrive.
5. **What keeps the plain order.** A `RevisionId` still compares as before. It
   is the address: the key in blocks, logs and catalogues, and the cursor
   within one session, where a session's own stamps only rise. Cuts, commits
   and feeds are a ledger's own as well.
6. **On disk nothing changes.** Catalogues hold rows by address and no answer
   that depends on the order. An existing ledger gives the agreed answers from
   the next open.
7. **Without a ledger.** A function that is given claims alone, such as
   `traverse`, cannot know who wrote its ledger's sessions. Give it
   `ClaimOrder::latest` of the claims if the ledger imports.
8. **Branches are one ledger's.** A merge that prefers the higher revision
   compares by address. The result is a new claim, and that one travels.

An open now reads `meta/writers.bin`, so one that is damaged stops the open; it
stopped the next import before.

### D-050-94 — A folder has one owner

Nothing stopped two processes from opening one database. Each keeps lengths,
counters and logs in memory, so each would write over the other. A server that is
restarted before its old process has ended does just that.

1. **Whoever opens or repairs holds the lock,** an exclusive lock of the system on
   the empty file `lock` in the folder. That goes for opens, the closed-database
   repairs, splits, key changes, and the source of `copy_database`.
2. **It does not wait.** A folder in use is `StorageError::InUse`, and nothing is
   changed. The same goes for a second open in the same process.
3. **A crash leaves nothing behind.** The system frees the lock with the process.
   The file stays, and has no meaning by itself.
4. **The last to go.** A closing database frees the folder after its last write.
5. A file system without locks opens as before, unprotected.

### D-050-95 — A database is backed up while it is in use

`copy_database` needs the database closed, so a server had to stop for a backup.

1. **What it holds.** `Database::backup` makes a folder with every commit that had
   returned at one moment and no part of any other. That includes a commit that is
   durable and that its shards could not take yet, and what was on branches.
2. **What waits.** Blocks do not change, so they are copied while commits go on.
   Then commits wait for a checkpoint and the copy of the tail logs and the small
   files. The seal limits bound that, not the size of the database. The commit log
   grows with the history: it is opened in the pause and read after it, up to the
   length it had. Syncing and checking come after the pause as well.
3. **A backup is a database** and one file more, `backup.manifest`, with the length
   and hash of each file. `backup::verify` and `backup::restore` compare them. An
   encrypted database's backup is encrypted under the same keys, and is verified
   without them.
4. **Damage is said, not hidden.** Every block and log is read on the way. One that
   is damaged in the database is backed up as it is and named in the report, so
   that nobody deletes the older backup that has it whole.
5. **Whole or not there,** as with `copy_database` (D-050-92).
6. **The same replica.** A backup stands in for the database it was made of. Every
   database now has its replica id from its creation, and an older one gets it
   before its first backup. Without it, a restored database would have minted
   another, and what it had sent out before would have come back as someone else's.

A restored database hands out session numbers again that the lost one had used
since the backup. Claims from both can meet in a ledger that synced with both: they
differ in their times, and imports tell them apart by those.

Embedded mode only, as online splits are.

### D-050-96 — A damaged branch log can be repaired

A branch log that is damaged before its last commit refuses the open (D-050-86),
and that kept main and every other branch shut as well.
`Database::repair_branch_logs` keeps each commit that passes its checksum, says
which bytes are lost, and copies the log aside first. As with shard logs, a backup
is the better way back. An encrypted log whose first 48 bytes are damaged has
nothing left to read, and neither has a damaged one from before 0.7.0: the branch
is then empty.

Not noticed still: a branch log cut exactly between two commits.

### D-050-97 — Two doors that stood open

1. **The clock's end.** A stamp has 48 bits for the time, and every clock stamps
   above the newest claim held (D-050-75). One imported claim at the end of that
   range left none: the next stamps read back as time zero, below everything. A
   claim stamped after the year 6429 (`validate::MAX_STAMP_MS`) is refused, by
   `import_batch` and `merge_claims` too. A clock that is a day or a year ahead is
   accepted as before.
2. **A server without tokens.** Everyone who reaches it has the grants given to
   `Server::bind`. So without `ServerConfig::auth`, grants are only given on a
   loopback address; `bind` refuses any other.

### D-050-98 — Nothing is dropped on the word of a cache

A read shows what the system's cache holds, which is not always what the disk
holds. Two places trusted it, and a commit that had returned could be lost.

1. **A crash, a restart, then a power cut.** An open found the claims of a crashed
   run in the shard logs, where nobody had synced them, and emptied the session
   logs that also held them. Until the system wrote the shard logs by itself, a
   power cut lost those commits, or the database did not open. Now an open writes a
   shard log anew and syncs it if it reaches past the last checkpoint, and syncs
   the session logs before it spreads a commit from them over the shards.
2. **An fsync that failed.** The kernel may drop what it could not write, still show
   it, and let the next fsync succeed (PostgreSQL, 2018). The next checkpoint
   believed that. Now a shard log whose fsync failed counts for nothing: the next
   checkpoint seals the shard, which writes its tail as a block and starts a new
   log. `commits.bin` is written anew. Session logs stay until that has worked. A
   session log already undid a failed group (D-050-23).

`stress plug` checks both. It stops the writer at a chosen fsync, rename, unlink or
truncate, and keeps a mirror of the folder with only what was synced.

### D-050-99 — What one connection can do to the others

1. **An id belongs to who queued it first,** from the assert and not from the
   commit. Two connections without a scope in common could queue claims to one new
   id, and the second commit replaced the first one's claim. An id is free again
   when its claims were never committed and the connection ends. Only the server's
   own connections are compared: the program that embeds the database is trusted.
2. **Before `Hello` a request has 4 KiB.** It had 64 MiB on each connection.
3. **Claims queued and not committed** are limited to
   `ServerConfig::max_uncommitted_bytes`, 256 MiB a connection.
4. **A connection holds 64 cuts.** The oldest is let go for the next, and its token
   is `InvalidCut`.
5. **An answer over 64 MiB** is `Rejected`; it closed the connection. A feed answer
   stops before that, and the next one goes on from the cursor.
6. **A request that panics** is `Internal`; it took its thread with it, and a few of
   them stopped the server.
7. **An index recipe takes `AccessLevel::Admin`** in its scope, because it decides
   for the whole database, and lookups of a kind it leaves out are refused.

### D-050-100 — Claims queued together have one time

Each claim had a time of its own, a little after the one before. When two writers
gave the same ids new values at the same moment, the times could alternate, and the
latest values were then some of one writer's and some of the other's, though each
commit was whole. `InfiniteDb::assert_claims` and a merge now give all their claims
one time and tell them apart by their sequence, so one writer's are all newer
(D-050-93). Claims queued by separate calls still have separate times: a session may
have read something in between.

### D-050-101 — Commits can be listed and read one by one

Imported one commit at a time, a history is the same on every copy: `cut_for_revision`
shows each save as it was. A page of the feed cannot be sent that way, because it may
end inside a commit, and several commits in one import become one.
`Database::commits_from` gives the spans of the commit log in order, and
`Database::commit_claims` exactly the claims of one. A position in that list is good
until the database closes, because recovery may order commits that overlapped in
another way. What has to remember a place for longer keeps its own list of spans, as
`infinite-db-sync` does.

### D-050-102 — An import writes only its own writers

Each import mints sessions of its own (D-050-65), and `meta/writers.bin`, which says
whose they are, was written whole for each. So the first sync of a ledger with many
saves took longer with every save: with 216,000 it was 5 MB of writing for each. The
file is now a log: an import adds one record with a check, and waits for the disk once.

The record is on the disk before any claim that needs it. So a last record that a crash
cut off belongs to an import that stored nothing, and is left out. It is told from
damage by what a crash can leave: a file that ends inside the record, or a whole 512
byte sector of zeros in it. Anything else that fails its check is an error, as before.

A file from before is read as it is. The first import that adds to it writes it again
as a log, and then an older build refuses the database. One that never imports stays as
it was.

### D-050-103 — An import looks a claim up, whatever its history

To skip a claim that is stored already, an import read every revision of its id. A
program that saves the same records again and again has long histories, so each save
took longer to send than the one before. Rows are in time order, so an import now finds
the rows of the claim's time, at most one for each writer, and reads only the one by
its writer. It also no longer goes through the writer's sessions, of which there is
one for every import (D-050-65).
