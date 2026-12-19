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

Versions in use: infinite-db `=0.5.1`, infinite-db-reader `=0.1.0` (feature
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
| R-1 | reader | Incremental `FeedSource::apply_chunk` | A live view costs per change, not per ledger size | P1 | 0.1.1 |
| R-2 | reader | A projection index maintained from the feed | QC and department views can share one derived index | P2 | 0.1.1 |
| R-3 | reader | An app tag namespace SES can reserve | SES's endpoint space tag (TagId 1) cannot collide with reader tags | P2 | 0.1.1 |
| F-9 | core | Revision history of one id as a supported read | Lost in-place edits can be listed and restored; it found aj's "criteria don't save" | P2 | 0.5.1 |
| F-10 | core | Read a set of ids as of one commit | An old criteria revision shows the surfaces it had then, not today's | P2 | 0.5.1 |
| R-4 | reader | Keyed lookup: (owner, key) to node | Value sync stops scanning every value of a project per save | P3 | 0.1.1 |
| R-5 | reader | Per-node staleness closure over `calc.input` with versions | "What is stale because f′c moved?" becomes one reader call | P2 | 0.1.1 |
| R-6 | reader | A typed-link check: endpoint must denote concept X | The f′c-only-from-f′c rule moves from SES code into a reader profile | P3 | 0.1.1 |
| R-7 | reader | Let a profile orient an end by role even when the stored polarity is set | `ses-graph/src/lens.rs` stops rebuilding claims before the reader sees them | P2 | 0.1.1 |
| R-8 | reader | Several containment kinds (and membership kinds with their region) in one profile | `code.contains` and `code.interior` nest without being renamed to `place` | P2 | 0.1.1 |
| R-9 | reader | A source that loads relationships by the scope of their ends | The code higraph reads ~5k claims however big the project ledger grows | P2 | 0.1.1 |
| R-10 | reader | `Admitted` from claims the caller re-read, with the cut it came from | No `admit` pass over claims that were just loaded at that cut | P3 | 0.1.1 |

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

Engine change (D-050-20): embedded `commit` certifies sealed and collision,
certifies replication when the policy is `NotApplicable`, and truncates the
live WAL to its header. Drop or `WriteSession::close` deletes a finished
`.wal` and its `.retire` marker. Open garbage-collects leftover session
files. SES pins 0.5.1 and deleted the `rotate` workaround.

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

Engine change (D-050-18, amended): after atomic publish, `commit` waits
until derivation has applied that intent. Live index reads wait until
indexes have applied every batch already published. `IntentCommitOutcome`
carries the committed `VersionVector`. `wait_indexes` is on `InfiniteDb`.
SES deleted the post-link seal.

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

Engine change: `live_ids` reads the latest-claim map. `query` and
`query_cut` return latest-live only. The old scan is `query_revisions`.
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

Engine change: each shard view keeps the latest claim and the revision
count since the last tombstone (D-050-22). SES `get` uses `fetch_latest`;
`version` uses `revision_count(..., since_tombstone: true)`.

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

Engine change (D-050-21): two-phase shard publish. A failed hold publishes
none of the intent. Recovery finishes or quarantines from the checkpoint.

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

Engine change (D-050-22): `find_by_tag` reads the latest-live tag index.
SES `find_tag` calls it and deleted `catalog.rs`.

### F-7 No way to discard a session's pending claims (P3)

Evidence: when an assert fails halfway through a command, the session
still holds the earlier claims and the next `commit` would publish them.
SES drops the session and opens a new one.

Proposal: `WriteSession::discard()` that drops the pending intent and
retires the log.

Engine change: `discard` drops the pending buffer, marks those revisions
failed, truncates the WAL to the last committed header, and leaves the
session open. SES calls `discard` on a failed apply.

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

Engine change: latest, live, and tag maps rebuild from claims on open.
SES open no longer bootstraps payloads. Persist those maps only if rebuild
dominates later.

SES works better because: desktop start time stays flat as an office's
history grows.

## Reader (infinite-db-reader)

### R-1 `FeedSource::apply_chunk` is O(ledger) per chunk (P1)

Evidence (reading `source.rs`): after merging a chunk, `apply_chunk`
recomputes `visible(&self.by_id)`, which walks and clones every live claim.
SES's live views get one chunk per command, so each write would cost a
full copy of the visible set.

Proposal: keep `claims` incrementally (touch only the ids in the chunk)
and return the changed ids from `apply_chunk`.

Reader change (0.1.1): `apply_chunk` updates only the ids whose winning
claim changed and returns those ids. `claims` stays a sorted live vec.

SES works better because: SES can build its catalog, the change feed
(Phase 2) and department views on `FeedSource` without the cost growing
with the ledger. SES still pins 0.1.0; adopting this is a later pass.

### R-2 A projection index maintained from the feed (P2)

Evidence: SES needs "live ids per scope" and "ids whose field F equals v".
Both are generic: a key extracted from each latest claim, kept current
from the feed. SES wrote them by hand (`catalog.rs`).

Proposal (domain-free, D-R16): `Projection<K>` built from a profile or a
closure `Fn(&Claim) -> Vec<K>`, maintained by `apply_chunk`, with live and
sealed reads and a crash-safe cursor like the incremental views.

Reader change (0.1.1): `Projection<K>` under the `incremental` feature,
keyed by a caller closure, with live and sealed lookup and a crash-safe
cursor.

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

Reader change (0.1.1): ids below `0x0100_0000` are the application band.
A kit namespace may sit entirely inside it or entirely above it. Built-in
profiles still read only the reader range.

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

Engine change: `history(id, view)` returns those claims, each with its
`RevisionId`. SES `history` stays payloads; `history_claims` names the
session and revision so restore can pin a cut.

SES works better because: every auto-saving screen gets undo for free,
and diagnosing "it didn't save" is one read, not a guess.

### F-10 Read several ids as of one commit (P2)

Evidence: criteria surfaces are separate nodes. Restoring an old criteria
revision from history shows today's surfaces, because SES can read the
criteria node's old payload but not "the surfaces as they were then".

Change: `as_of(commit)` for `get` and `edges_at`.

Engine change: `cut_for_revision` rebuilds the version vector recorded
when that commit published. Latest, live, tag, history, and incident reads
honor that cut. SES criteria history loads surfaces and blocks at the
copy's cut.

SES works better because: history entries and issued calcs can show the
whole picture at a point in time (criteria with their surfaces, a calc with
the values it linked).

### R-4 Keyed lookup by owner and key (P3)

Evidence: `ses_codes::sync_values` reads every value of a project
(`value.of` edges, then each payload) on every criteria save to find the
node for `material/fc`. About 40 values per project today.

Change: a projection index (owner, key) to node, kept from the feed (see R-2).

Reader change (0.1.1): a `Projection` keyed by `(owner, key)` answers the
lookup. The extractor is the caller's closure.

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

Reader change (0.1.1): `staleness_closure` takes the input kind, consumer
and source roles, a pin extractor, and a version function. Missing sources
are stale, and staleness closes transitively. The reader does not parse
SES attrs.

SES works better because: a project dashboard of stale calcs is one call.

### R-6 Typed links as a reader rule (P3)

Evidence: `CalcStore::checked_links` refuses a link unless the value's
`code.denotes` quantity equals the input's concept.

Change: a reader constraint "endpoint role `source` must denote concept X".

Reader change (0.1.1): `typed_endpoint` checks that a named role denotes
an expected concept through a caller-named denotes kind.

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

Reader change (0.1.1): `Profile.orient_by_role`, default off. When on,
`role_polarity` wins over stored polarity.

SES works better because: the lens passes the cut's claims straight
through; no copies, and the reader's view keeps the real claim kinds.

### R-8 Several containment kinds in one profile (P2)

Evidence: the code library nests by two relationships (`code.contains`
provision in section, `code.interior` formula in provision). The profile
has one `containment_kind`, so the lens renames both to `place` (and
`code.adopts` / `code.scope` to `member`, carrying the region as a tag).

Change: `containment_kinds: Vec<String>`, and membership kinds paired with
their region value.

Reader change (0.1.1): `containment_kinds` plus `membership_regions`.
A claim `region_tag` still wins when present. Profile encoding is version 2;
version 1 still decodes.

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

Reader change (0.1.1): `EndScopeSource` loads live nodes in the given
scopes, then `incident` and `fetch_latest` for edges whose every end is
one of those nodes. Scoped `CutSource` reads `live_ids` instead of
bootstrapping the whole cut.

SES works better because: reading the code higraph stays at library size
(about 30 ms) on a ledger with years of project data.

### R-10 Admitted from re-read claims (P3)

Evidence: after the R-7 rebuild, `lens.rs` calls `admit(&claims, &cut)` to
get an `Admitted`, which filters claims it already knows the cut admitted.

Change: an `Admitted::from_cut_claims` for claims that came from a
`CutSource` at that cut. Disappears with R-7.

Reader change (0.1.1): `Admitted::from_cut_claims` keeps the cut and does
not run `admits` again. `admit` stays for raw slices.

## Measurements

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
