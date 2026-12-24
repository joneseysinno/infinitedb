# infinite-db and infinite-db-reader: feedback from SES

SES is the first real consumer of infinite-db 0.5 and infinite-db-reader
0.1, and aj grows all three together. This log is the hand-off between
them: what SES ran into, what change would fix it, and **why SES works
better after that change**. Each entry is evidence first (a measurement, a
test, or a line of code), then a proposal.

How to use it:

* Add an entry when SES works around the engine or the reader, or when a
  number looks wrong. Give it the next id (F- for the core, R- for the
  reader) and never renumber.
* When aj ships a change, set the entry's status to the version that fixed
  it, delete the SES workaround in the same change, and rerun the bench.
* Priority: **P1** blocks a planned SES phase or risks data; **P2** removes
  SES code or a footgun; **P3** speed or polish.

Versions in use: infinite-db `=0.5.1`, infinite-db-reader `=0.1.1` (feature
`higraph`; used only inside `ses-graph`, for `Graph::higraph`, since
2026-12-05).

## Summary

| Id | Area | Change | SES gains | Pri | Status |
| --- | --- | --- | --- | --- | --- |
| F-1 | core | Session logs retire themselves | No file growth; one session per command becomes free | P1 | 0.5.1 |
| F-2 | core | A commit that is visible to every read when it returns | Removes the seal-after-commit rule every consumer must know | P2 | 0.5.1 |
| F-3 | core | Live ids of a scope (and kind), latest revision only | `list` without SES's catalog; fixes a resurrect-after-delete trap in `query` | P2 | 0.5.1 |
| F-4 | core | `fetch_latest` and a revision count | `get` and `version` stay O(1) as histories grow | P3 | 0.5.1 |
| F-5 | core | State that a commit is visible all at once, and test it | SES's all-or-nothing promise rests on it | P1 | 0.5.1 |
| F-6 | core | Optional index on tag values | `find` becomes an engine query once Phase 1b moves fields to tags | P2 | 0.5.1 |
| F-7 | core | `WriteSession::discard()` | A failed command is thrown away explicitly | P3 | 0.5.1 |
| F-8 | core | Faster cold open; bootstrap that can skip payloads | Desktop starts faster with a large ledger | P3 | 0.5.1 |
| R-1 | reader | Incremental `FeedSource::apply_chunk` | A live view costs per change, not per ledger size | P1 | 0.1.1, not used yet |
| R-2 | reader | A projection index maintained from the feed | QC and department views can share one derived index | P2 | 0.1.1, not used yet |
| R-3 | reader | An app tag namespace SES can reserve | SES's endpoint space tag (TagId 1) cannot collide with reader tags | P2 | 0.1.1, not used yet |
| F-9 | core | Revision history of one id as a supported read | Lost in-place edits can be listed and restored; it found aj's "criteria don't save" | P2 | 0.5.1 |
| F-10 | core | Read a set of ids as of one commit | An old criteria revision shows the surfaces it had then, not today's | P2 | 0.5.1 |
| R-4 | reader | Keyed lookup: (owner, key) to node | Value sync stops scanning every value of a project per save | P3 | 0.1.1, not used yet |
| R-5 | reader | Per-node staleness closure over `calc.input` with versions | "What is stale because f′c moved?" becomes one reader call | P2 | 0.1.1, not used yet |
| R-6 | reader | A typed-link check: endpoint must denote concept X | The f′c-only-from-f′c rule moves from SES code into a reader profile | P3 | 0.1.1, not used yet |
| R-7 | reader | Let a profile orient an end by role even when the stored polarity is set | `ses-graph/src/lens.rs` stops rebuilding claims before the reader sees them | P2 | 0.1.1, cannot use yet (R-11) |
| R-8 | reader | Several containment kinds (and membership kinds with their region) in one profile | `code.contains` and `code.interior` nest without being renamed to `place` | P2 | 0.1.1, used |
| R-9 | reader | A source that loads relationships by the scope of their ends | The code higraph reads ~5k claims however big the project ledger grows | P2 | 0.1.1, used |
| R-10 | reader | `Admitted` from claims the caller re-read, with the cut it came from | No `admit` pass over claims that were just loaded at that cut | P3 | 0.1.1, used |
| R-11 | reader | Role polarity per (kind, role), not one map for every kind | `lens.rs` stops rebuilding nest and membership claims | P2 | 0.1.2 |
| F-11 | core | One sync per commit, and one buffered write per claim batch | `apply` drops from about 7 fsyncs to 1 or 2; on Windows 34 ms to an estimated 5 to 10 ms | P1 | 0.5.2 |
| F-12 | core | `incident` filtered by kind | `edges_at(node, Some(kind))` on a hub reads only that kind | P2 | 0.5.2 |
| F-13 | core | `live_ids` and `find_by_tag` that cost the scope, not the ledger | `list` of a small space stays µs as drafting and the code library grow | P1 | 0.5.2 |
| F-14 | core | Per-scope commit watermark (the cut of the last commit that touched a scope) | SES's in-memory space stamps become engine reads that survive a restart and see every writer | P3 | in 0.6.1 (D-050-64) |
| F-15 | core | `FeedStream::cursor()` (the version vector the stream has reached) and a way to bound a catch-up | SES's ledger change feed stops rebuilding the cursor claim by claim and can page a long catch-up instead of resetting | P3 | in 0.6.1 (D-050-64) |
| F-16 | core | A sealed cut that does not checkpoint, or a cheap "cut now" | `pinned()` (every consistent page) stops costing a checkpoint, about 1 ms here and an fsync-bound wait on Windows | P2 | in 0.6.1 (D-050-64) |
| F-17 | core | Say when a commit is not recorded; record commits from before the commit log | Exact criteria history for sessions 1 to 56, after a one-time backfill | P1 | in 0.7.0 (D-050-67) |
| F-18 | core | A branch merge applies what the branch wrote | Branches become safe to use | P1 | in 0.7.0 (D-050-66) |
| F-19 | core | Read and write a branch; drop it | "What if?" with every suite's existing reads | P2 | in 0.7.0 (D-050-71) |
| F-20 | core | A note and a cause on a commit | Who and why in the ledger, and "did step two run?" after a crash | P2 | in 0.7.0 (D-050-68) |
| F-21 | core | A feed of some scopes and kinds | The watcher wakes for what it watches | P3 | in 0.7.0 (D-050-69) |
| F-22 | core | Open ledgers share threads and a cache | One server can host one ledger per company | P2 | in 0.7.0 (D-050-70) |
| F-23 | core | Find an old revision by tag | Version 1 of a template without reading 200 | P3 | in 0.7.0 (D-050-69) |
| R-12 | reader | Package a subgraph with its open ends | Share a workflow without leaking a client or a rate | P2 | in 0.3.0 (D-R18) |
| R-13 | reader | Standing rules over the feed | The six workflow signals as rules, at the cost of the change | P2 | in 0.3.0 (D-R17) |
| R-14 | reader | Read a higraph (any family) on a branch | `Graph::higraph` answers "what if?" too | P3 | in 0.3.0 (D-R7) |

## 0.7.0 round (2026-12-23)

F-17 to F-23 and R-12 to R-14 are described in SES's copy of this log
(`docs/infinite-db/feedback.md` in ses2027), whose statuses lead. What the
work here found:

* **F-17.** The records of sessions 1 to 56 were not lost. 0.5.0 never wrote
  any. Try the backfill on a copy of the ledger first: `guess_commit_spans`
  is a guess until someone has looked at it.
* **F-18** was worse than logged: merging a branch with no edits revived
  deletes on main. It also dropped tags.
* **F-20** is a claim in the commit, not bytes in the commit record, so the
  file format stays and a cause can be asked for.
* **F-22** shares threads and the block cache. The rest of a small ledger's
  memory is its indexes, so close ledgers nobody is using.

4 vCPU Linux container, 2026-12-23, release build:

| Operation | Before | 0.7.0 |
| --- | --- | --- |
| threads, 100 open ledgers | 1,400 | 10 with one runtime |
| memory, 100 open ledgers of 1,000 claims | 366 MB | 351 MB with one runtime |
| open one of them | 7.8 ms | 8.3 ms with one runtime |
| commit one claim, a session each | 351 µs | 467 µs with a note |
| commit one claim on a branch | rewrote the overlay | 130 µs |
| rule over 5,000 members, one change | not possible | 1.2 µs |
| the same over 50,000 | not possible | 1.9 µs |

What SES can do next: pin 0.7.0 and 0.3.0 once published, run the backfill
and drop the ADR 0122 fallback, commit with notes, subscribe with a filter,
and turn the six signals into rules. A sum such as "payments cover the
invoice" is not a rule; keep a tag or an edge that says so.

## 0.6.0 review (2026-12-20)

aj asked for a review of every entry before the jump to 0.6.0, against
`main` after PRs 9 to 17 (lazy indexes, endpoint routing, shard splits,
evictable blocks, paced checkpoints, the durability window). Every entry
still has its engine or reader change and a test on `main`. Two things are
not done yet:

* **Nothing past 0.5.1 / 0.1.1 is on crates.io.** SES pins crates.io, so
  F-11, F-12, F-13 and R-11 are shipped here but not usable by SES. `main`
  also holds breaking changes (`VersionVector` is no longer a tuple struct,
  commit log v3, format 7 after a split), so the next release is 0.6.0,
  not 0.5.2.
* **F-1 and F-11 did not hold together.** F-11 measured a long-lived
  session. SES opens one session per apply (F-1), and that path still made
  about 7.7 fsyncs per apply on `main`: `counters.bin` rewritten on every
  `open_session` (two fsyncs and a rename), a new WAL fsynced and its
  directory synced at create, and a `.retire` marker written, synced,
  renamed and deleted for each session at the next checkpoint. That is
  SES's Windows "one-session put p50 8.18 ms" against "long-lived commit
  p50 1.04 ms". D-050-54 fixes it: 2.2 fsyncs per apply on Linux (the WAL
  and, for a new file, its directory) and 1 on Windows, where the
  directory sync is a no-op.

`cargo run -p infinite-db --release --example ses_feedback_bench` runs
SES's `ledger_bench` rows in this tree, one session per apply as SES does.
4 vCPU Linux container, 2026-12-20, p50:

| Operation | `main` (85d8714) | with D-050-54 |
| --- | --- | --- |
| open empty ledger | 7.1 ms | 5.7 to 6.1 ms |
| apply: put one node (session per apply) | 761 µs | 229 to 267 µs |
| apply: link a 3-way hyperedge | 772 µs | 225 to 236 µs |
| apply: expect + put, 400+ revisions | 742 µs | 264 to 338 µs |
| commit in a long-lived session | 152 µs | 126 to 133 µs |
| get (`fetch_latest`, 400+ revisions) | 0.78 µs | 0.71 µs |
| version (`revision_count`) | 1.9 µs | 1.7 µs |
| `incident`, hub with 200 edges | 8.8 µs | 8.4 µs |
| `incident`, one of 4 kinds on a 2,300-edge hub (F-12) | 33 µs | 30 µs |
| `incident`, all kinds on that hub | 187 µs | 171 µs |
| list 300 (`live_ids` + `fetch_latest`) | 78 µs | 70 µs |
| list of one record in ~10,000 claims (F-13) | 0.46 µs | 0.42 µs |
| `find_by_tag` (F-6, F-13) | 0.39 µs | 0.36 µs |
| sealed `live_ids` of one record (F-13) | 0.41 µs | 0.37 µs |
| sealed `fetch_latest`, 400+ revisions (F-13) | 0.85 µs | 0.81 µs |
| apply: 5,000 puts in one command | 24 ms | 19 ms |
| reopen, 10,205 live ids | 40 ms | 35 ms |

Syscalls per apply (strace, 100 applies, one claim each):

| | fsync | open | rename |
| --- | --- | --- | --- |
| session per apply, `main` | 7.69 | 7.22 | 1.65 |
| session per apply, D-050-54 | 2.17 | 2.70 | 0.02 |
| long-lived session | 1.15 | 0.07 | 0.01 |

Per entry, on `main` with D-050-54:

| Id | Holds on main? | Guarded by |
| --- | --- | --- |
| F-1 | Yes; no files left in `sessions/` after the bench. Cheap since D-050-54 | `write_path.rs`, `session_per_apply.rs` |
| F-2 | Yes, as amended by D-050-46: commit does not wait for indexes, a read waits for its own cut | `reads.rs::live_incident_sees_every_returned_link_commit`, `lazy_index.rs` |
| F-3 | Yes; `query` is latest-live | `reads.rs::delete_does_not_resurrect_old_revisions_in_query` |
| F-4 | Yes; under 1 µs at 400 revisions | `reads.rs::fetch_latest_and_revision_count_match_full_history` |
| F-5 | Yes (D-050-21) | `reads.rs` C3 tests, `commit_sync_failure.rs` |
| F-6 | Yes | `reads.rs::find_by_tag_*` |
| F-7 | Yes | `reads.rs::discard_drops_pending_claims_and_keeps_the_session` |
| F-8 | Yes; reopen of 10k live ids 35 ms | `reads.rs::reopen_rebuilds_latest_live_and_tag_maps` |
| F-9 | Yes | `reads.rs::history_stops_at_the_last_tombstone` |
| F-10 | Yes | `reads.rs::as_of_hides_later_surface_revisions` |
| F-11 | Long-lived: yes (1 WAL fsync). Session per apply: only with D-050-54 | `fsync_count.rs`, `session_per_apply.rs` |
| F-12 | Yes; one kind of four is 5.7x cheaper than all | `reads.rs::incident_kind_filter_reads_only_that_kind` |
| F-13 | Yes; scope reads stay under 0.5 µs at 10k claims, live and sealed | `reads.rs::live_ids_of_one_scope_ignores_other_scopes`, `f13_scope_and_commit_cost` (ignored bench) |
| R-1 | Yes | `source.rs::apply_chunk_matches_a_cold_visible_rebuild` |
| R-2, R-4 | Yes (`Projection`) | `projection.rs::apply_matches_rebuild_and_tombstone_drops_keys` |
| R-3 | Yes; ids below `TagRegistry::APP_TAG_END` are the application's | `registry.rs::a_kit_range_cannot_straddle_the_application_band` |
| R-5 | Yes | `rules.rs::a_missing_source_is_stale_and_staleness_closes` |
| R-6 | Yes | `typed_endpoint` tests |
| R-7, R-11 | Yes (reader 0.1.2, unpublished) | `role_polarity_by_kind` tests |
| R-8, R-9, R-10 | Yes, used by SES | `code_shape.rs`, `source.rs::end_scope_source_keeps_links_whose_ends_stay_inside` |

Open for 0.6.0:

* Publish infinite-db 0.6.0 and infinite-db-reader 0.2.0 (the reader's
  public types carry the core's breaking `VersionVector`), then SES pins
  them, deletes `reoriented` in `lens.rs` (R-11) and reruns
  `ledger_bench` on Windows.
* With `durability_window` set, dropping a session flushes the window, so
  a session per apply gets none of its benefit (measured 877 µs against
  761 µs without it). Handing the unsynced log to the window instead would
  let SES's applies share one fsync.
* The directory fsync for a new WAL remains on Linux. Recycling finished
  WAL files would make a session per apply exactly one fsync there.

## Core (infinite-db)

### F-1 Session logs never retire by themselves (P1)

Evidence: a spike that opened one `WriteSession` per command left two files
per session in `ledger/sessions/` (51 sessions → 102 files, nothing
removed). A long-lived session's log grows for the life of the process, so
every claim is on disk twice. Retiring needs three marks and a call:

```rust
inner.mark_session_wal_sealed(id, last)?;
inner.mark_session_wal_collision_evaluated_through(id, last)?;
inner.mark_session_wal_replication_confirmed_through(id, last)?;
inner.retire_session_wal(id)?; // true; leaves a `<id>.retire` marker file
```

SES workaround (`ses-graph/src/tx.rs`, `rotate`): one session, commit per
apply, rotate every 1024 commits. ADR 0004 decision 5 had to change because
of this.

Proposal: in the embedded profile (no replication), `commit` records the
three marks itself, and `WriteSession` retires its log on drop or on an
explicit `close()`. Clean up `.retire` markers on open.

Engine change: infinite-db 0.5.1 certifies the embedded gates on `commit`,
truncates the live WAL, and deletes finished logs on drop, `close`, or
open. SES pins `=0.5.1`, uses one session per apply, and deleted `rotate`.

SES works better because: the plan's "one session per command" becomes the
simple, correct choice again, the disk holds each claim once, and no
consumer has to learn the replication marks to stop a leak.

### F-2 `incident` can lag a commit that has returned (P2)

Evidence: right after `commit`, a live `incident(node)` missed the new edge
7 times in 200 (spike, release build). `seal()` fixes it and is cheap
(about 1 µs to 0.1 ms measured). The docs say so, but it is easy to miss:
SES's tests caught it only statistically.

SES workaround: `apply` seals after any command that changes relationships.

Proposal: return what is needed to wait on from `commit` (`IntentCommitOutcome`
carrying the cut, plus `db.wait_indexed(&outcome)`), or a `commit_visible()`
that returns only after the indexes hold the intent.

Engine change (D-050-18, amended): `commit` returns only when `fetch`,
`incident`, and the other reads see the intent. SES deleted `seal_now`.

SES works better because: "durable and visible to the next read" becomes
one call, and every future reader of SES data (QC, departments) is safe by
default.

### F-3 No "live ids of a scope" read; `query(scope)` returns old revisions (P2)

Evidence: `Database::query(scope)` drops tombstone claims but keeps every
earlier revision of the same id, so a deleted node's old revisions still
come back (spike: 3 revisions plus a tombstone of one id, all 3 returned).
It also clones every shard snapshot, O(all claims). `iterate_kind` needs a
registered frame and a sealed cut.

SES workaround: `catalog.rs` keeps live ids per space, rebuilt from
`bootstrap` at open and maintained by `apply`.

Proposal: `live_ids(scope, kind: Option<&Kind>, view) -> Vec<NodeId>` from
an index like the incidence index's `latest_live`; rename `query` to
`query_revisions` (or make it latest-only).

Engine change: `live_ids` is the live-id read. `query` is latest-live.
SES `list` uses `live_ids` then `fetch_latest`.

SES works better because: `Graph::list` becomes a direct engine read, SES
memory no longer holds a copy of every id, and nobody can resurrect a
deleted record by listing a scope.

### F-4 `fetch` returns the whole history (P3)

Evidence: `get` and `version` call `fetch(id)` and use only the last
revision or a count. Today `get` takes about 1 µs because histories are
short. Calc nodes and criteria are saved often, and every save is a
revision, so the cost grows with use.

Proposal: `fetch_latest(id, view) -> Option<Claim>` and
`revision_count(id, view, since_tombstone: bool)`.

Engine change: both reads are on the shard view. SES `get` and `version`
use them.

SES works better because: the hottest reads stay constant-time however
long a record's history gets, which matters once history is the audit
trail (ADR 0004 decision 8).

### F-5 Is a commit visible all at once? (P1, question)

Evidence (reading `write.rs`, not a failure seen): `commit_session_intent`
enqueues the intent shard by shard, syncing each. If shard 2 fails after
shard 0 took its batch, can a reader see half the command until restart?
The intent checkpoint is already in the session log, so recovery likely
restores the whole command, but the in-memory window is not documented.

Proposal: state the invariant ("an intent is visible entirely or not at
all, in memory and after recovery") in SEMANTICS.md, and add a
fault-injection test that fails one shard mid-commit (there is already
`testing_fail_next_sync`).

Engine change (D-050-21): a commit is visible entirely or not at all.
SES keeps the all-or-nothing tests.

SES works better because: SES promises suites "all or nothing" per command
and rests that on this; with it written down SES can delete its last
defensive code.

### F-6 Payload is opaque, so field lookups are SES's job (P2)

Evidence: SES's `find(space, field, value)` is served by lazy field
indexes in `catalog.rs` that parse JSON payloads. That is right for an
engine that treats payload as opaque, but Phase 1b moves the findable
values (project code, status, name key, rate class) into claim tags.

Proposal: an optional index on `(scope, kind, TagId, value)`, declared per
kind, with `find_by_tag(..)`. Live and sealed reads like `incident`.

SES works better because: after Phase 1b, every `find` is an engine query
at a cut (so "projects with status active at last month's cut" works), and
SES's field index code goes away.

Update 2026-12-09 (ADR 0036): SES now writes node tags (`Op::put_record`,
keys from 16 up, text as a stable FNV-1a 64-bit hash) and answers
`Graph::find_tag` from its own tag index, rebuilt at open from the claims'
tags without reading a payload. An engine `find_by_tag` would replace that
index one-for-one.

Engine change (D-050-22): `find_by_tag`. SES `find_tag` calls it and
deleted `catalog.rs`.

### F-7 No way to discard a session's pending claims (P3)

Evidence: when an assert fails halfway through a command, the session
still holds the earlier claims and the next `commit` would publish them.
SES drops the session and opens a new one.

Proposal: `WriteSession::discard()` that drops the pending intent and
retires the log.

Engine change: `discard` drops the pending claims and keeps the session.
SES calls it on a failed apply.

SES works better because: the failure path is explicit and leaves no
orphan log.

### F-8 Cold open and bootstrap cost (P3, watch)

Evidence: first open of an empty ledger took 359 ms in a cold spike run and
6.5 ms warm; reopening 5,902 claims takes about 32 ms (bench below).
`bootstrap` hands back every claim with its payload, which SES only needs
for ids and scopes at open.

Update 2026-12-19, Windows, infinite-db 0.5.1: SES open no longer
bootstraps. Reopening 5,902 claims takes 170 ms on that bench.

Proposal: none yet. Watch as data grows; a bootstrap that can skip
payloads, or R-1's persisted cursor, would keep start time flat.

Engine change: open rebuilds latest, live, and tag maps from claims.
SES open no longer bootstraps payloads.

SES works better because: desktop start time stays flat as an office's
history grows.


### F-11 A commit costs about seven fsyncs (P1)

Evidence, 2026-12-19, `ledger_bench` under `strace -f -c`, Linux container,
902 commits: 0.5.0 made 4,529 fsyncs (4 on the session WAL and 1 on a shard
log per commit). 0.5.1 makes 6,332: 5 on the session WAL, 1 on the shard
log, 1 on `meta/commits.bin`, plus an `ftruncate` of the WAL and a fresh
open of `commits.bin` and the session's `.retire` marker per commit. The
WAL writes each claim as three unbuffered `write` calls (length, bytes,
checksum). Same machine, commit average went from 0.92 ms to 2.05 ms. On
aj's Windows machine `FlushFileBuffers` is several ms each, so one put is
34 ms (feedback measurements below).

Proposal: in the embedded profile, make the WAL the only file synced on
commit (one sync), write the batch's frames as one buffer, and let shard
logs and `commits.bin` be rebuilt from the WAL on recovery, synced at a
checkpoint (every N commits or on close). Certify the gates in memory and
truncate the WAL at the checkpoint, not every commit. Keep `commits.bin`
and the marker open. On Windows, try a write-through handle
(`FILE_FLAG_WRITE_THROUGH`) for the WAL instead of `FlushFileBuffers`.

Engine change: infinite-db 0.5.2 fsyncs the session WAL once per embedded
commit, writes the batch as one buffer, and checkpoints shards and
`commits.bin` every 64 commits and on close. SES pins `=0.5.2`.

Update 2026-12-19, Windows release after S5: commit p50 of a fresh id
with a 200-byte payload was 1.21 ms at 1k ids and 1.30 ms at 100k ids.

Audit 2026-12-19 found B1–B4; fixed before publish.
B1: checkpoint no longer clears another session's uncommitted claim frames.
B2: a failed WAL sync rolls back and keeps the session pending.
B3: a torn unsynced shard tail no longer blocks open.
B4: checkpoint waits for an in-flight commit before truncating its WAL.

SES works better because: every save, drag, and edit is one `apply`; the
desktop feels instant only when that is a few ms on Windows.

### F-12 `incident` cannot filter by kind (P2)

Evidence: `Graph::edges_at(node, Some(kind))` reads every edge on the node,
then fetches and drops the other kinds. A project or code-library hub holds
hundreds of edges of many kinds; 203 call sites use `edges_at`.

Proposal: `incident(node, polarity, kind: Option<&Kind>, view)` from an
index keyed `(node, kind)`.

Engine change: infinite-db 0.5.2 adds `incident(node, polarity, kind, view)`.
SES `edges_at` passes the kind through.

SES works better because: a page that follows one relationship pays for
that relationship, not for every link on the hub.


### F-13 `live_ids` reads the whole ledger (P1)

Evidence: in 0.5.1, `live_ids(scope, ..)` clones the latest claim of every
id in every shard (payload included) and then keeps the ones in `scope`.
`find_by_tag` walks every tag key of every shard to find one key. A
`ReadView::Sealed` read of `live_ids`, `revision_count`, or `fetch_latest`
scans every claim snapshot. Bench, 2026-12-19: `list` of a space holding one
record, in a ledger of about 8,000 claims, takes 1.9 ms; the cost grows with
the ledger, not the space. SES calls `list` 22 times outside tests, six of
them on the code library.

Proposal: keep a per-shard `scope -> set of live ids` map beside `latest`
(maintained where `latest` is), answer `find_by_tag` with a `HashMap::get`
on `(scope, tag, value)` (kind as a filter after), and give sealed reads the
same maps as of the cut, or a per-id revision list so they can binary-search.

Engine change: infinite-db 0.5.2 keeps live ids per scope, every id written
in a scope, and a per-id revision list on each shard view. `live_ids` reads
the scope set. `find_by_tag` looks up `(scope, tag, value)` and filters kind
after. Sealed `fetch_latest` and `revision_count` walk that revision list
and load one claim when the payload is needed. Collision and map refresh
read the revision list instead of cloning every payload. SES pin and
`list` / `find_tag` stay in the SES tree.

SES works better because: `list` and `find_tag` stay constant as the office's
ledger grows, so no SES-side catalog ever has to come back.

Also seen: `expect + put` on a node with 400+
revisions takes 2.8 ms against 1.7 ms on a fresh node, after SES stopped
reading history on that path (step 2). The extra time is inside `commit`.

Update 2026-12-19, in-crate Windows release after the maps landed:
`commit` of one put on a fresh id was 1.20 ms p50; on an id with 400
revisions it was 1.07 ms p50. `live_ids` of a one-record scope stayed
0.3 µs after 2,000 ids were added in another scope. Sealed `fetch_latest`
of that 400-revision id was 0.6 µs. The 2.8 ms vs 1.7 ms gap was the
history clone on collision and map refresh.

Update 2026-12-19, Windows release after S5: `live_ids` of a one-record
scope was 0.3 µs, and 0.5 µs after 2,000 ids in another scope. Sealed
`fetch_latest` of a 400-revision id was 0.6 µs. Fresh-id commit p50 was
1.27 ms; a put on the 400-revision id was 1.19 ms.

### F-14 No "last change to this scope" read (P3)

Evidence, 2026-12-19: SES caches the code library's derived reading (157 ms
to rebuild) until the library changes (ADR 0119). To know when it changed,
`ses-graph` counts commits per space in memory, so the count resets on every
open and cannot see another writer.

Proposal: `last_commit(scope) -> Option<VersionVector>` (or a per-scope
sequence) kept with the shard views' latest maps.

SES works better because: derived values can be checked against the ledger
itself, also across a restart or a second writer (sync in 0.5.2).

Engine change: `last_commit(scope) -> Option<ScopeCommit>` (session,
revision, vector). It is not the bare vector asked for, because an import
can leave a vector unchanged. An id moving out of a scope counts as a
change to it. Take it before deriving, or derive at `ScopeCommit::cut()`.

### F-15 A feed stream does not show where it has reached (P3)

Evidence, 2026-12-19: SES's change feed (ADR 0120) keeps a client's place as
a version vector and calls `subscribe(&from).next_chunk(n)`. The stream tracks
its own position but has no getter, so `ses-graph::feed` rebuilds the vector
from each claim's session and revision. A catch-up longer than 20,000 claims
is answered with a reset (the client reloads), because a chunk cannot say
"stopped here, more to come" in a form SES can hand back as a cursor.

Proposal: `FeedStream::cursor() -> VersionVector`, valid after each
`next_chunk`, so a long catch-up can be paged.

SES works better because: the cursor comes from the engine, not from SES's
reading of claim stamps, and a client that was away a long time catches up in
pages instead of reloading every open screen.

Engine change: `FeedStream::cursor()`. Page with `next_chunk(n)`, keep
`cursor()`, and go on while `remaining()` is not zero. Midway it can fall
inside a commit; once `remaining()` is zero it does not.

### F-16 Every seal is a checkpoint (P2)

Evidence, 2026-12-21, 0.6.0: `seal_vector` waits for the vector and the
indexes, then calls `checkpoint()`, which takes the commit gate and syncs
shard tails and `commits.bin`. `ledger_bench` "pinned(): take a cut" went
from under 1 µs on 0.5.1 to 0.98 ms. SES seals for every pinned page
(ADR 0118), every higraph read and every as-of view; the change feed
stopped sealing (it reads `read().version_vector()` now, 2 µs per poll).
On Windows each checkpoint fsync is several ms, and it holds commits back
while it runs.

Proposal: a seal that only waits for the vector and the indexes (the cut is
readable without the tail being durable), with checkpoints left to their
own schedule; or a `read().cut()` that answers a `SealedCut` for what is
already stable.

SES works better because: consistent pages cost what live ones do again, and
reads never queue behind a checkpoint.

Engine change: both. `seal` no longer checkpoints, and `read().cut()`
returns the cut at once. The same work fixed cuts that could hold part of a
commit; 0.6.0 can show that through `read().version_vector()`.

## Reader (infinite-db-reader)

### R-1 `FeedSource::apply_chunk` is O(ledger) per chunk (P1)

Evidence (reading `source.rs`): after merging a chunk, `apply_chunk`
recomputes `visible(&self.by_id)`, which walks and clones every live claim.
SES's live views get one chunk per command, so each write would cost a
full copy of the visible set.

Proposal: keep `claims` incrementally (touch only the ids in the chunk)
and return the changed ids from `apply_chunk`.

SES works better because: SES can build its catalog, the change feed
(Phase 2) and department views on `FeedSource` without the cost growing
with the ledger.

### R-2 A projection index maintained from the feed (P2)

Evidence: SES needs "live ids per scope" and "ids whose field F equals v".
Both are generic: a key extracted from each latest claim, kept current
from the feed. SES wrote them by hand (`catalog.rs`).

Proposal (domain-free, D-R16): `Projection<K>` built from a profile or a
closure `Fn(&Claim) -> Vec<K>`, maintained by `apply_chunk`, with live and
sealed reads and a crash-safe cursor like the incremental views.

SES works better because: the catalog becomes a few lines of profile, and
the same primitive serves QC queues, "all calcs that read this criteria
revision", and department dashboards.

### R-3 App tag namespace (P2)

Evidence: SES stores each relationship end's space in endpoint tag
`TagId(1)` (`ses-graph/src/claims.rs`). The reader reserves tag ranges for
its profiles (`TagRegistry`, spans of at least 2^12).

Proposal: document the range an application may take, or have SES
register an `ses` namespace through `TagRegistry` stored as claims. SES
will move its tags there in Phase 1b either way.

SES works better because: a reader profile can never read SES's space tag
as a weight or name.

Update 2026-12-09: SES node tags use keys from `Tag::FIRST_KEY` (16) up,
numbered per space. Still not registered with `TagRegistry`.

### F-9 Revision history of one id as a supported read (P2)

Evidence: aj reported "design criteria still do not save". The ledger held
every in-place auto-save of the criteria node, so `Graph::history` (new,
`ses-graph/src/lib.rs` `payload_history`: every payload since the last
tombstone) showed the cause at once: the "Residential preset" button
replaced the whole criteria (site, seismic, snow) and the next auto-save
wrote that over revision 16. SES now lists those copies in the criteria
history panel so a wiped revision can be restored.

Change: a documented `history(id)` read (revisions since the last delete,
oldest first, with commit time), instead of SES filtering `fetch`.

Engine change: `history(id)`. SES `history_claims` returns the session
and revision of each copy.

SES works better because: every auto-saving screen gets undo for free,
and diagnosing "it didn't save" is one read, not a guess.

### F-10 Read several ids as of one commit (P2)

Evidence: criteria surfaces are separate nodes. Restoring an old criteria
revision from history shows today's surfaces, because SES can read the
criteria node's old payload but not "the surfaces as they were then".

Change: `as_of(commit)` for `get` and `edges_at`.

Engine change: `cut_for_revision`. SES criteria history loads surfaces
and blocks at that cut.

SES works better because: history entries and issued calcs can show the
whole picture at a point in time (criteria with their surfaces, a calc with
the values it linked).

### R-4 Keyed lookup by owner and key (P3)

Evidence: `ses_codes::sync_values` reads every value of a project
(`value.of` edges, then each payload) on every criteria save to find the
node for `material/fc`. About 40 values per project today.

Change: a projection index (owner, key) to node, kept from the feed (see R-2).

SES works better because: value sync is O(changed values).

### R-5 Staleness closure over versioned input edges (P2)

Evidence: `ses-calc-store` decides staleness per binding: the binding's
recorded `source_version` against the source's version now
(`store.rs` `bindings`). With values as nodes this is precise (changing
wind does not stale a footing linked to f′c, test
`only_the_linked_value_moving_makes_the_calc_stale`), but asking "what is
stale in this project" loads every calc.

Change: the reader's `staleness_closure` taking SES's `calc.input` edges
with a `source_version` attr as provenance pins.

SES works better because: a project dashboard of stale calcs is one call.

### R-6 Typed links as a reader rule (P3)

Evidence: `CalcStore::checked_links` refuses a link unless the value's
`code.denotes` quantity equals the input's concept.

Change: a reader constraint "endpoint role `source` must denote concept X".

SES works better because: the rule is data in the code graph, so other
suites (drafting, QC) get the same check without SES code.

### R-7 Role-based orientation for claims with a stored polarity (P2)

Evidence: SES writes every relationship subject first (first end Tail),
whatever it means: `code.contains` is `item → in`, so the part is the tail.
The place forest wants the container at the tail. `Profile.role_polarity`
only applies to `Polarity::Neutral` ends, so `ses-graph/src/lens.rs`
rebuilds each nesting and membership claim with new ends (same id, session
and revision) before handing them to `Higraph::read`.

Change: a profile option "orient by role", where `role_polarity` wins over
the stored polarity for the kinds the profile names.

SES works better because: the lens passes the cut's claims straight
through; no copies, and the reader's view keeps the real claim kinds.

### R-8 Several containment kinds in one profile (P2)

Evidence: the code library nests by two relationships (`code.contains`
provision in section, `code.interior` formula in provision). The profile
has one `containment_kind`, so the lens renames both to `place` (and
`code.adopts` / `code.scope` to `member`, carrying the region as a tag).

Change: `containment_kinds: Vec<String>`, and membership kinds paired with
their region value.

SES works better because: with R-7 the SES side of a higraph is only a
profile (data), which is what D-R16 wants a domain kit to be.

### R-9 Load relationships by the scope of their ends (P2)

Evidence: SES keeps every relationship in one link scope (1000) with the
end's space as an endpoint tag. `CutSource { scopes: [21, 1000] }` loads
every relationship in the ledger to find the ~3k that touch the library.
Today the ledger is mostly the library, so it is 4,973 claims; it grows
with every time entry and calc link.

Change: a source (or selector pushed into the core read) that keeps
relationships whose ends are in given scopes, or per-scope link scopes as
a documented pattern.

SES works better because: reading the code higraph stays at library size
(about 30 ms) on a ledger with years of project data.

### R-10 Admitted from re-read claims (P3)

Evidence: after the R-7 rebuild, `lens.rs` calls `admit(&claims, &cut)` to
get an `Admitted`, which filters claims it already knows the cut admitted.

Change: an `Admitted::from_cut_claims` for claims that came from a
`CutSource` at that cut. Disappears with R-7.

### R-11 Role polarity is one map for every kind (P2)

Evidence, 2026-12-19, reader 0.1.1: `Profile.orient_by_role` (R-7) reads
`role_polarity`, one `role -> polarity` map for the whole profile. The code
library's spec names `edition` as the blob of `code.scope` (its symbols)
and as the member of `code.adopts` (its bundle), so `edition` must be a
tail on one kind and a head on the other. One map cannot say that, so
`ses-graph/src/lens.rs` still rebuilds each nest and membership claim with
two ends before the reader sees it. R-8, R-9 and R-10 are in use: SES's own
kinds name containment and membership (regions per kind, no renaming), the
higraph loads only its spaces through `EndScopeSource` (51 nodes in a ledger
with 2,600 other links: 2,401 claims read and 9.6 ms before, 101 claims and
2.8 ms after), and `Admitted::from_cut_claims` replaces the second admit.

Proposal: `role_polarity_by_kind: BTreeMap<(String, String), Polarity>`
(kind, role), checked before `role_polarity`, kept in the stored profile
encoding.

Reader change: infinite-db-reader 0.1.2 adds `role_polarity_by_kind`.
Lookup checks `(kind, role)` before `role_polarity`. Stored profiles are
encoding version 3; versions 1 and 2 still decode. SES stays on `=0.1.1`
until a later pin that writes the profile and deletes `reoriented`.

SES works better because: the lens hands the reader SES's claims as stored,
and a profile alone says what each relationship means.

## Measurements

Same machine, 2026-12-19, 4-core cloud container (Linux), crates.io
`=0.5.1` and reader `=0.1.1`, compared with the commit before the bump
(a2203ce, 0.5.0):

| Operation | 0.5.0 | 0.5.1 |
| --- | --- | --- |
| open empty ledger | 6.9 ms | 3.9 ms |
| apply: put one node | 0.80 ms | 2.04 ms |
| apply: link a 3-way hyperedge | 1.19 ms (with seal) | 1.93 ms |
| apply: expect + put | 0.83 ms | 1.97 ms |
| get | 4 µs | < 1 µs |
| edges_at, 1 edge | 7 µs | 2 µs |
| edges_at, hub with 300 edges | 1.58 ms | 0.43 ms |
| list 300 | 1.10 ms | 0.62 ms |
| apply: 5,000 puts in one command | 78 ms | 79 ms |
| commit (average of 902) | 0.92 ms | 2.05 ms |
| reopen with 5,902 claims | 52 ms | 34 ms |

Reads got 1.5 to 3.7 times faster; a commit got 2.2 times slower (F-11).

Step 2 (2026-12-19, same container): SES's `version` and Put checks no longer
read a node's history. `version` on a node with 500 revisions went from
76 µs to under 1 µs. New bench rows: `expect + put` on 400+ revisions
2.8 ms (engine side, F-13 note), `edges_at` for one of four kinds on a hub
of 2,300 edges 2.9 ms (F-12), `list` of one record in about 8,000 claims
1.9 ms (F-13).

`cargo run -p ses-graph --release --example ledger_bench`, Windows,
2026-12-19, infinite-db 0.5.1:

| Operation | Time |
| --- | --- |
| open empty ledger | 54 ms |
| apply: put one node | 34 ms |
| apply: link a 3-way hyperedge | 42 ms |
| apply: expect + put | 34 ms |
| get | 1 µs |
| edges_at, 1 edge | 4 µs |
| edges_at, hub with 300 edges | 0.80 ms |
| list 300 | 0.75 ms |
| find_tag | < 1 µs |
| apply: 5,000 puts in one command | 428 ms |
| commit (average of 902) | 37 ms |
| seal (average of 0) | 0 |
| reopen with 5,902 claims | 170 ms |

`cargo run -p ses-graph --release --example ledger_bench` stays in the SES
tree after the pin. In-crate Windows, infinite-db 0.5.2, 2026-12-19:
one-session put p50 8.18 ms, long-lived commit p50 1.04 ms.

Earlier numbers, 4-core cloud container, 2026-12-04, infinite-db 0.5.0:
open 6.5 ms, apply 0.96 ms, commit 0.93 ms, 5,000 puts 42 ms, reopen
32 ms. Those runs sealed after links; this run does not. Almost all of an
`apply` is still the commit's fsyncs.

Code library higraph (2026-12-05, `cargo test --release -p ses-codes`,
same container): the shipped library is 4,973 claims (about 2,000 records
and 3,000 relationships).

| Operation | Time |
| --- | --- |
| `CodeHigraph::read` (seal, load, re-orient, `Higraph::read`, enclosure per bundle and edition) | 27-34 ms |
| `master::load_catalog` (whole library back as a catalog, via `list` + `edges_at`) | 15 ms |
| import of the whole release into an empty ledger | one command |
