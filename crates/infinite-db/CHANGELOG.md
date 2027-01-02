# Changelog

## 0.8.0

For databases on a server. Works with `infinite-db-vkey` 0.6.1;
`infinite-db-reader` 0.4.0 requires it. The files keep their format, but
a database that imports cannot be opened by 0.7.0 afterwards (D-050-102).
[INFINITEDB_ON_A_SERVER.md](https://github.com/joneseysinno/infinitedb/blob/main/docs/INFINITEDB_ON_A_SERVER.md)
says how to run one.

May need a change in your code:

- Opening a database that is open already, in this process or another, is
  `StorageError::InUse`. It went ahead, and the two damaged each other
  (D-050-94). The repairs, `split_shard`, `copy_database` and the key functions
  refuse it too. A database folder has a new empty file, `lock`. `copy_database`
  of 0.7.0 does not know it and stops there; delete the file first if you go back.
- `Server::bind` refuses grants without `ServerConfig::auth` on an address other
  computers can reach (D-050-97).

Also new:

- `Database::commits_from` lists the commits in order, and
  `Database::commit_claims` reads the claims of one, so that a sync can send whole
  saves (D-050-101).
- Importing many saves one by one no longer gets slower with each: an import adds
  to the list of writers instead of writing it again (D-050-102), and
  looks a claim up instead of reading its whole history (D-050-103).
- A database no longer keeps about 1.5 KB in memory for every session that ever
  wrote while it was open.
- `Database::backup` copies an open database, with commits waiting only for the
  copy of its logs. `backup::verify` and `backup::restore` check every file
  against the backup's manifest (D-050-95, SES feedback F-24).
- Fixed: a crash, a restart and then a power cut could lose commits that had
  returned, or leave a database that did not open. So could one failed fsync.
  0.7.0 has this (D-050-98).
- Fixed: two sessions that saved the same ids at the same moment could leave a
  mix of both. Claims of one `assert_claims` call have one time (D-050-100).
- Fixed: one connection to the server could take over ids that another had
  queued, stop its threads, and use memory without limit. There are limits now,
  such as `ServerConfig::max_uncommitted_bytes` (D-050-99).
- The `server` feature builds with Rust 1.85, as the crate says it does.
- `Database::repair_branch_logs` opens a database again that one damaged branch
  log kept shut (D-050-96).
- Fixed: an imported claim stamped at the very end of the clock's range made
  every later edit sort before everything. Such a claim is refused (D-050-97).
- A new database has its replica id from the start and not from its first sync,
  so that every copy of its folder knows whose copy it is.

The latest value, the same everywhere:

- Fixed: ledgers with the same claims could show different latest values. When
  two claims of a record had the same time, a session number that differs from
  ledger to ledger decided. Now the true writer does, so every ledger agrees,
  existing ones from their next open (D-050-93). Nothing on disk changes.
- Added: `Database::claim_order` and `ClaimOrder`, to ask which of two
  revisions is newer. Do not compare `RevisionId`s for that in a ledger that
  imports from others.
- Fixed: a judgment that arrived after a newer revision of itself replaced it
  in the index until the next open, and a tombstone without the subject did not
  bury one.
- Changed: a damaged `meta/writers.bin` stops the open. It stopped the next
  import before.

## 0.7.0

Breaking for callers on 0.6.1. Answers SES feedback F-17 to F-23. Works with
`infinite-db-vkey` 0.6.1; `infinite-db-reader` 0.3.0 requires it.

Breaking changes, in short:

- `OpenOptions` has a field `runtime`. A literal that names every field needs
  `runtime: None`; one that ends in `..OpenOptions::default()` does not.
- `ReadView` has a variant `Branch` and is `#[non_exhaustive]`.
- `append_branch` validates claims and gives them revisions of the branch's
  own; it kept whatever revision they came with. Unknown branches, and main,
  fail with `EngineError::BranchNotFound`.
- `cut_for_revision` fails with `EngineError::CommitNotRecorded`. It prints
  the same text.
- Opening a ledger whose `meta/commits.bin` is missing though its checkpoint
  knows one is an error. It opened with an empty log.
- `CollisionEvaluation::revisions` and `sessions` are methods; they were
  fields. The type no longer implements `PartialEq`, and `collision::evaluate`
  and `evaluate_with` are not public.
- `OpenOptions` has a field `log_checksums`. The same applies as to `runtime`.
- The server checks grants on reads. A server bound with no grants and no
  tokens answers reads with nothing.
- `Kind::new` and `Role::new` take `impl AsRef<str>`; they took
  `impl Into<String>`. Text, `String` and references to them work as before.
- `RevisionMeta` has methods `revision()`, `session()` and `tombstone()`; they
  were fields.
- `SessionWalStore::gc_checkpointed_logs` is gone, and `ShardState` takes a
  `ShardLog` where it took a `File`.
- On disk: new databases are format 10 (checksums on tail logs), which 0.6.1
  refuses. An existing database keeps its format, and 0.6.1 opens one 0.7.0
  wrote, commit notes included. Once something is written on a branch, 0.6.1
  refuses it ("truncated branch file") until 0.7.0 drops that branch.

Encryption (D-050-90 to D-050-92).

- `OpenOptions::encryption` encrypts a new database: every file but the format
  number, with AES-256-GCM. The master key stays with the caller, behind the
  trait `encryption::KeyProvider`; `encryption::MasterKey` holds one in memory.
- The key is checked first. A wrong, missing or unreachable one is an error
  (`StorageError::WrongKey`, `KeyRequired`, `KeyUnavailable`) and changes no
  file. `KeysDamaged` and `NotEncrypted` are new too.
- `encryption::change_master_key`, `set_recovery_key`, `recover_master_key` and
  `add_data_key` work on a closed database.
- `copy::copy_database` copies an existing database into a new encrypted one,
  under other keys, or back to a plain one. It compares the two at the end.
- An encrypted database is format 11. An existing database is not encrypted in
  place, and one opened without `encryption` keeps its format and its files.
- `OpenOptions` has a field `encryption`. The same applies as to `runtime`.
- Functions that take a database's folder take any `Root`: a path as before,
  or what `encryption::unlock_root` returns for an encrypted database.
- `examples/encryption_cost` measures it. On the machine it was built on, a
  page read from disk took 6% longer and a one-claim commit 9%, without the
  time the disk takes. Files grew by less than 1%.

Saved catalogues (D-050-88).

- `OpenOptions::saved_catalogue` keeps the index rows of sealed blocks on disk
  and reads them when a query needs them. An open then reads only what is still
  in the logs: 4 million links open in under 0.1 s instead of 4.3 s, and hold
  19 MB instead of 3.2 GB. Off by default.
- It costs disk (about twice the bytes of the blocks) and time per lookup: a
  link by id took 0.1 ms instead of 0.005, a node's links 0.3 ms instead of
  0.003.
- With it on, damage inside a block is found when the page is read, not at the
  open; `quarantined_blocks` names the block after the next open.
- `OpenOptions` has a field `saved_catalogue`. The same applies as to `runtime`.

Opening large databases (D-050-87).

- Opening is nearly six times faster on 4 CPUs: 4 million links take 3.9 s,
  they took 22 s. On one CPU it is three times faster. It used to read every block
  twice, one shard at a time. Files do not change.
- `ShardQueue::spawn_in` and `ShardState::open` take the shard's blocks, from
  `block_codec::load_shard_blocks`.

Damaged branch logs (D-050-86).

- New: `Database::torn_branch_logs`. A last commit on a branch that is cut
  short or damaged was dropped without a word. It is now reported at each open,
  and the log is copied before anything is written over it.
- Fixed: a damaged length inside a branch log hid every commit after it. The
  open is refused, as for other damage there.

Memory, connections and large data (D-050-82 to D-050-85).

- A link takes about 0.9 KB of memory; it took 2.3 KB. A process that loads a
  million links peaks at 1.3 GB instead of 3.2 GB.
- One client can no longer keep others out by holding every connection of a
  server. It may use them all until someone else needs one.
- `traverse` and `is_acyclic` over one edge with many ends cost its ends, not
  their square.
- Fixed: closing a database left its shard I/O threads running, about one per
  CPU, so a program that opened and closed many ran out of threads.
- A commit no longer reads the whole log of an earlier large load, nor waits
  for a block that began just before a checkpoint. The longest of 1,000,000
  steady writes takes 15 to 50 ms; it took 500 to 900 ms.
- Loading, reopening and searching a chart with very many places no longer
  slows down with the square of their number.

One busy company on a shared server (D-050-80, D-050-81).

- Sealed blocks are written behind the commits. With one client writing flat
  out on a database shared by 1,000 companies, the slowest 1 in 100 lookups of
  the others take 3 ms; they took 1.3 s. A commit past the seal limits returns
  before its block exists: call `Database::seal` where that matters.
- The server takes turns between tenants, and saves leave a thread free for
  lookups.
- `EngineRuntime::threads` counts the threads that write blocks. There is one
  for every two I/O threads.
- A checkpoint syncs its logs at once and skips unchanged ones.

Found by the stress test (D-050-74 to D-050-79).

- Fixed: when the disk was full during a seal and the program carried on,
  saved claims could be lost for good.
- Fixed: a damaged record in a shard's tail log could be read as data. New
  databases checksum them. Set `OpenOptions::log_checksums = Some(true)` once
  to add checksums to an existing one. `Database::repair_shard_logs` keeps
  what is readable of a damaged log.
- Fixed: after the computer's clock had been ahead, edits were refused, or
  committed and stayed hidden, until real time caught up.
- Fixed: a connection to a shared database could read scopes it has no grant
  for, replace a claim in one by reusing its id, and merge a branch that
  wrote to one.
- A server request takes 0.09 ms; it took 44 ms.
- With a session per commit, checkpoints no longer stop all writers while
  they delete session logs. The longest pause in 70,000 commits is 34 ms; it
  was 411 ms.

Hot ids and wide claims (D-050-72, D-050-73).

- Fixed: `incident`, `chart_cell` and `chart_box` could answer from an older
  revision when two sessions wrote one id and the older stamp committed last.
- Fixed: a place that moved to another container, or an id that became another
  kind, stayed in the first container's chart.
- 80,000 edits of one id take 0.8 s; they took 51 s. A claim with 160,000
  endpoints is written and indexed in 0.1 s; it took 2.9 s.

Branches (D-050-66, D-050-71).

- Fixed: merging a branch brought back claims deleted on main and reported
  conflicts on ids the branch never wrote. A merged claim lost its tags.
- `ReadView::Branch`, `branch_view`, `open_branch_session`, `branches` and
  `drop_branch`: read and write a branch as you do main.
- A commit on a branch appends to its log; it rewrote the whole overlay.
- A merge points pins on branch revisions at the revisions main got.

Commits (D-050-67, D-050-68).

- `commit_with` and `CommitNote`: who, why and because of what, as a claim in
  the commit. `commit_note`, `commits_caused_by`.
- `unrecorded_claims`, `guess_commit_spans`, `record_past_commits` and
  `reconstructed_commits` record commits from before 0.5.1, which had no
  commit log. `repair_commit_log` rebuilds a lost one.

Reads (D-050-69).

- `subscribe_where` and `FeedFilter`: a feed of some scopes and kinds.
- `revision_where` and `history_rev`: an old revision without reading the
  ones after it.

Many ledgers (D-050-70).

- `EngineRuntime` and `OpenOptions::runtime`: ledgers share threads and one
  block cache budget. `examples/many_ledgers` measures it.

## 0.6.1

Additive for callers on 0.6.0: the public API only grows. Two behaviours
change, both described below: `seal` no longer checkpoints, and one foreign
writer can have several local sessions. `infinite-db-reader` 0.2.0 and
`infinite-db-vkey` 0.6.0 work with it unchanged.

Repeated imports (D-050-65).

- Fixed: a second `import_batch` with claims of a writer already imported
  changed cuts taken before it, and a feed cursor from before it skipped
  the new claims. A cut taken while an import ran could hold part of it.
  Each import's new claims now go into sessions of their own.
- Changed: one foreign writer can have several local sessions. Use
  `writer_of`, not the session id, to tell writers apart.
- `Database::locate_revision`: the stored revision a reference names, also
  when the reference was imported before its target.
- `meta/writers.bin` becomes version 2 once a writer is imported twice.
  Older builds then refuse imports and exports on that database.

Cheap cuts, feed cursors and scope commits (D-050-64, SES feedback F-14,
F-15, F-16). No on-disk change from these.

- Changed: `seal` no longer checkpoints. Under a `durability_window`, call
  `Database::flush_durable` first if a cut must survive a crash.
- `ReadTxn::cut`: the repeatable cut of a read, at once.
- Fixed: a version vector or cut taken while a commit was finishing could
  admit part of that commit, or a commit without one that came before it.
- `FeedStream::cursor`: where the stream has reached, to page a catch-up
  over several subscribes. Streams read claims a chunk at a time.
- `last_commit(scope)` and `ScopeCommit`: the commit that last changed a
  scope. Equal values mean nothing changed, also across a reopen.

## 0.6.0

Breaking for callers on 0.5.1. 0.5.2 was never published; everything listed
under it below ships in 0.6.0. Requires `infinite-db-vkey` 0.6.0.

Breaking changes, in short:

- `VersionVector` is a struct with accessors and names only open sessions
  (D-050-45); `FrameVersionPin` is `VersionVector`. The commit log is v3.
- `idb:` kinds are reserved; an unknown `idb:` kind is refused.
- `infinite-db-vkey` 0.6.0 is required (its `Trie::insert` and
  `encode_measured` return `Result`).
- On-disk format: new databases are format 9 (compressed blocks). A 0.5.1
  database (format 6) opens and stays 6 until a shard splits (7), it
  stores a version 3 claim (8), or it is opened with
  `block_compression = Some(true)` (9). 0.5.x builds refuse 7 and above.
- Every public error enum is `#[non_exhaustive]` (`EngineError`,
  `ValidateError`, `StorageError`, `ClaimCodecError`, `FeedError`,
  `ApiError` and the rest), so a `match` on one needs a `_` arm. New
  variants are then additive in later releases.

Fixed: `Database::ingest` could hang when every lane failed (for example
`CapacityFull`) while the claim reader was blocked on a full queue. The
receiver now drops with the last lane, so the ingest returns the error.

Signatures are checked and blocks are stored compressed (D-050-63).

- `signature` module: `Database::sign_ed25519`, `verify_signatures`,
  `signing_bytes`; `SignatureCheck`, `CheckedSignature`. Signatures cover a
  replica-neutral form, so they survive stamping and imports. Replaces
  `claim_codec::signing_bytes`. New dependency `ed25519-dalek`.
- Block format 7: LZ4-compressed 16 KiB pages (`lz4_flex`, pure Rust).
  `OpenOptions::block_compression`; `format::FORMAT_VERSION_V9`. New
  databases compress; existing ones opt in. About 1.6x smaller blocks on
  HITOS.
- `ifcbench sizes` reports where claim bytes go; `--plain-blocks`.

Claim codec version 3 (D-050-62), phases 2 to 4 of the claim format audit.
Claims without the new facets encode as before; a database moves to format
8 only when it first stores a version 3 claim, and older builds then refuse
to open it.

- Version 3 extensions with a critical bit: `ClaimCodecError::TooNew`,
  `BadExtension`; unknown optional extensions round trip
  (`Claim::unknown_extensions`). `claim_codec::extension`.
- `claim_codec::claim_digest` (blake3 of the canonical bytes) and
  `signing_bytes`.
- `WorldTime`, `WorldInstant`, `TimePrecision`: world time before 1970 and
  at any precision. `Claim::with_world_time`, `world_time`;
  `ValidateError::InvalidWorldTime`.
- `Endpoint::with_pin`, `pin`: point at one revision of a node.
- `ClaimSignature`, `Claim::with_signatures`, `signatures`.
- Replication: `replica::{ReplicaId, Writer, ImportBatch}`,
  `Database::replica_id`, `export_batch`, `import_batch`, `origin_form`,
  `writer_of`; `ClaimOrigin`, `Claim::origin`; `EngineError::UnknownWriter`.
  Imports are re-stamped into local sessions per true writer.
- `format::FORMAT_VERSION_V8`; `UnsupportedFormat` now reports 8 as
  supported.

System kinds, kind definitions and unary claims (D-050-61), phase 1 of the
claim format audit. Claim bytes do not change; a default database is
unchanged on disk.

- `idb:` is the reserved system namespace: `idb:place` is the place kind
  in every database, and an unknown `idb:` kind is refused
  (`ValidateError::ReservedKind`). `kind::SystemKind`, `SystemKindNames`.
- `OpenOptions::system_kind_names`: `BareAndPrefixed` (default, as before)
  or `PrefixedOnly`, where `place`, `chart` and the other bare names are
  ordinary user kinds. Fixed at creation (`meta/system_kinds.bin`);
  `StorageError::SystemKindNamesMismatch`. `Database::system_kind_names()`.
- `_named` variants: `IndexRecipe::claim_named`, `resolve_frame_named`,
  `judgments_by_subject_named`, `merge_ids_named`, `merge_id_named`,
  `BranchOverlay::merge_sources_named`, `ChartIndex::from_claims_named`,
  `JudgmentIndex::from_claims_named`, `chart::container_of_named`,
  `IndexPlan::from_sorted_claims_named`.
- `kind_definition::KindDefinitionClaim` and `Database::kind_definitions()`:
  kinds that record their payload encoding, roles, owner and meaning.
  `ValidateError::KindDefinitionMalformed`.
- A generic claim may have one endpoint.

The tag index and scope sets spill to sorted run files too (D-050-60).
Past their share of `index_memory_bytes` (half of it, split across the
shards), each shard writes its tag and scope entries to sorted runs and
checks each run entry against the id's latest revision on read, so the
answers stay the same. On HITOS a 128 MiB index budget took peak RSS from
3.80 to 2.27 GiB.

- `IndexRuns` gains `key_runs` and `key_entries`.
- `ShardView::live_in`, `ids_in` and the new `tag_ids` return owned `Vec<NodeId>`.

Claim format guards (D-050-59), phase 0 of the claim format audit. The
bytes the encoder writes do not change.

- `merge_claims` refuses a different claim under a stored `(id, revision)`
  with `EngineError::TwinRevision` and skips one stored byte for byte. Two
  different claims under one key could be stored before, and one was lost
  on reopen.
- Session ids and per-session sequences end instead of wrapping:
  `EngineError::IdSpaceExhausted`, `ClockSkewError::SequenceExhausted`.
- Strict decoding: `ClaimCodecError::BadFlag`, `NonCanonical`,
  `BadProvenanceFlags`.
- New validation: `SessionMismatch`, `TooLarge` (payload 1 GiB, labels
  64 KiB), `LabelNotNormalized` (kinds and roles must be NFC, no outer
  whitespace). `validate::check_envelope` also runs on imports.
- Golden corpus `tests/fixtures/claims_golden.txt`.
- New dependency: `unicode-normalization`.

Incidence rows past a memory budget go to sorted run files (D-050-58).
`OpenOptions::index_memory_bytes` (default: an eighth of `memory_budget`,
or all in memory; half of it goes to incidence) caps the rows each index partition holds; older rows
are written to immutable sorted runs under `index_runs/` and merged in
tiers. Reads return the same answers. Runs are scratch, rebuilt at every
open. On HITOS a 64 MiB budget took peak RSS from 3.78 to 2.93 GiB.

- `Database::index_runs()` returns `IndexRuns { runs, rows, failed_spills }`.

Plan changes build in the background (D-050-57). Committing, changing or
retiring an `index_recipe` now returns at once; the new indexes build off
the commit path while reads and writes go on, and reads stay correct
meanwhile by scanning what the old maps leave out. Recipes can also declare
scope sets (`with_scopes`) and place charts (`with_charts`); an undeclared
scope or chart is scanned or built on the fly with the same answer.

- `Database::index_status()` returns `IndexStatus { declared, built, error }`.
- `Database::wait_index_plan(timeout)`, `scope_indexed(space)`,
  `chart_indexed(container)`.
- Recipe format version 2; version 1 recipes read as all scopes and charts.
- `meta/index_plan.bin` now caches tags and scopes.

Indexes are declared by claims (D-050-56). A claim of kind `index_recipe`
(`IndexRecipe::new().with_tags([..]).with_reverse_kinds([..]).claim(id, scope)`)
names which tags get a tag index and which kinds get reverse rows. With no
recipe, everything is indexed as before. Once a recipe is live, only what
recipes name is indexed.
Reads return the same results either way: `find_by_tag` on an undeclared tag
scans instead. On HITOS, declaring storey plus rooted types took a 4-writer
load from 21.7 s and 3.77 GiB to 12.9 s and 2.21 GiB.

- `Database::index_plan()`, `Database::tag_indexed(tag)`.
- New reserved kind `index_recipe`; a payload that is not a recipe is refused.
- `meta/index_plan.bin` caches the last tag selection (rebuildable).

Streaming ingest within a memory budget (D-050-55).
`Database::ingest(claims, IngestOptions::default())` loads any iterator of
claims on parallel lanes, holds at most a set number of bytes of them in
flight, and sizes each batch from the measured cost per claim. Revisions
of one id keep their order. HITOS (1.1M claims, 4 lanes) loads in 14-28 s
depending on `target_commit`.

- Shards share a pool of I/O threads instead of one thread each, so a
  split adds no thread. `OpenOptions::io_threads` (default: one per CPU,
  at least one per shard at open).
- `OpenOptions::memory_budget`: half to the block cache, a quarter to
  claims in flight in `ingest`.

A session per command costs about one commit (D-050-54, feedback F-1 with
F-11). Before, each `open_session`, its first commit and the checkpoint
that retired it made about 7.7 fsyncs on Linux; now 2.2, and 1 on Windows.
On `examples/ses_feedback_bench` a session-per-apply put went from 761 µs
to about 230 µs p50.

- Session ids are leased 64 at a time, so `counters.bin` is written once
  per 64 `open_session` calls. A crash skips the unused rest of a lease.
- A new session log is not fsynced at create; its first commit syncs it
  and its directory entry. A log shorter than its header reads as empty.
- Embedded mode writes no `.retire` markers, and a checkpoint's log gc
  syncs `sessions/` once instead of once per log.
- New `examples/ses_feedback_bench` runs SES's `ledger_bench` rows in this
  tree. `docs/feedback.md` has the 0.6.0 review of every entry.

Shards split while the database is open (D-050-53). `Database::split_live(shard)`
copies the shard's sealed blocks with commits running, pauses commits
only to move the rest, and swaps the router and shards in one step.
Splitting a 125,000-claim shard took 0.76 s, and the longest commit waited
10.8 ms.

- `Database::routing()` now returns `Arc<Router>`, because the router can
  change while the database is open.
- Open removes shard files the router does not name (a split's parent, or
  a child of a split that crashed before its commit).

Commits can be visible at once and durable within a bound (D-050-52).
`OpenOptions::durability_window: Some(d)` (embedded mode, default `None`)
writes each commit's log without an fsync and flushes all sessions within
`d`. A crash loses at most the last window, always as a prefix of commits
in order, never half a commit. With a 5 ms window, one claim per commit
ran 8.3k claims/s on 1 session (was 4.0k), 21.0k on 4 (was 12.1k) and
18.9k on 8 (was 14.0k).

- `Database::flush_durable()` waits until every returned commit is durable.
- `Database::durability_window()` reports the window of this open.
- ifcbench takes `--durability-window MS`.

A session opened after a commit now always stamps after that commit
(D-050-50). Before, a new session could stamp before an older session's
commit made in the same millisecond, so the older claim read as the
latest. `open_session` now seeds the new session's clock past the newest
committed stamp.

Streams of small commits are much cheaper (D-050-49). On ifcbench with one
claim per commit (4 vCPU), 1 session went from 2.2k to 3.4k claims/s, 4
sessions from 3.2k to 10.8k, and 8 sessions from 1.6k to 13.1k. Batches of
1,000 are unchanged.

- A commit whose claims all land in one shard takes one round trip to that
  shard's I/O thread instead of four.
- Embedded commits queue their `commits.bin` record instead of waiting for
  it. A failed queued append is rebuilt from the WALs at the next
  checkpoint.
- `OpenOptions::checkpoint_overhead` (default `Some(0.05)`) paces
  count-triggered checkpoints so they take at most about 5% of wall time,
  measured from the last checkpoint's cost. `None` keeps the count alone.

Shards can split (D-050-48). Routing is now a suffix trie over the mixed
id, so splitting a shard looks at one more bit and moves only that shard's
claims. Existing databases convert on open by writing `meta/routing.bin`;
no claim moves and an unsplit database stays format 6.

- `Database::split_shard(path, options, shard)` splits a shard of a closed
  database into two, under new shard ids. The first split writes format 7,
  which older builds refuse.
- `Database::routing()` returns the `Router`: the live leaves, their shard
  ids, the base count and the epoch. `occupancy()[i]` is the shard at
  `routing().leaves()[i]`.
- `OpenOptions::shard_count` is the base count. It is still recorded and
  checked (D-050-29), but the live shard count can be higher after splits.

Incidence rows route by the node they index (D-050-47), so `incident(x)`
reads and waits on one partition instead of asking every one, and the
partition count is chosen at each open.

- `OpenOptions::index_partitions`: incidence partitions, each on its own
  thread. 0 (the default) means one per available CPU; at most
  `MAX_INDEX_PARTITIONS` (64). It is not stored and is independent of
  `shard_count`. `Database::index_partitions()` reports it.
- A revision that points an edge at another node retires the old row in
  the old node's partition; the global worker keeps one `u64` per claim id
  to know where a claim's rows went.
Sealed blocks leave memory once they are durable (D-050-51). A heap
profile of the full HITOS IFC model showed where memory went; this
release removes the duplicates it found and lets the rest be evicted.
On the full HITOS model (1.1M claims) the write takes 26.8 s instead of
45.6 s and peaks at 4.3 GiB RSS instead of 8.3 GiB. A reopened database
keeps 3.26 GiB of live heap instead of 4.58, or 2.57 GiB with
`block_cache_bytes: Some(0)`, and a sealed point read takes 4.7 µs instead
of 217 µs.

- `OpenOptions::block_cache_bytes` bounds the decoded sealed claims kept in
  memory, across all shards. `None` (the default) keeps every block
  decoded, as before. Past the budget, least recently used pages leave
  memory and are read back from the block file, one page of about 16 KiB
  at a time, checked against a checksum taken when the block was written
  or opened. `Database::block_cache_stats` reports budget, resident bytes,
  hits, misses and evictions.
- A read that holds decoded claims keeps them, so eviction never changes
  what a reader sees. Compaction pins the blocks it replaces before
  deleting their files, so a view loaded before it keeps reading them.
  If an evicted block's file is gone or changed, the read panics and names
  the block instead of reporting durable claims as absent.
- Sealed point reads binary search the block instead of scanning it
  (ifcbench finding 1). Each revision row in the shard view now names its
  block, so the `NodeId → blocks` id index, the in-memory per-block id
  lists and the `id_index` module are gone. The block file format is
  unchanged.
- No claim body is held twice. `ShardView::latest` is gone (the latest is
  the last revision row), the feed index keeps `(session, revision, id)`
  keys and resolves them through the shard views, and revision rows carry
  their tags, so tag reads need no body. `ShardView::since_tombstone` and
  `revision_total` are gone; `ShardView::revision_counts` derives both.
- A tag key that names one id holds it inline, and a few ids are a sorted
  slice (`shard_view::IdSet`). The persistent set allocated about 1.2 KB
  for one id, which made the tag map a quarter of the heap on HITOS.
- Seal publishes in time proportional to the sealed claims: it moves the
  tail's revision rows to the new block instead of deriving every shard
  map from every claim again.
- Compaction cuts its output at the seal limit, so a compacted shard is
  many blocks covering id ranges instead of one block.
- Reads of many claims (`query`, `query_cut`, the feed and `bootstrap`)
  collect keys first and decode each page once.

Indexes derive lazily, per shard, and only for the kinds you choose
(D-050-46). The full HITOS IFC model (1.1M claims) loads in 45.6 s with one
writer instead of 134.6 s, and in 28.7 s with four writers and a reverse
index for rooted kinds only.

- `commit` no longer waits for index derivation. A read waits for its own
  cut instead, so a returned commit is still visible to the next
  `incident`, chart, judgment or `subscribe` read (D-050-18 amended).
- Incidence is split into one partition per shard, each on its own thread.
  A global worker numbers each batch, and a read sees a batch split across
  partitions whole or not at all. `incident` fans out to every partition,
  so its p50 rises from about 5 µs to 15 µs on HITOS.
- `OpenOptions::reverse_index` takes `ReverseIndex::All` (default),
  `Only(kinds)` or `Except(kinds)`. A kind left out gets no node → claim
  rows; its claims' endpoints still say where they point. `incident` with
  a left-out kind returns the new `EngineError::KindNotIndexed`.
  `Database::reverse_indexed(kind)` reports the policy. The policy is not
  stored; reopen rebuilds under the one given.
- A commit's shard phases (hold, flush, publish, seal check) are started
  on every shard before any is awaited, instead of one shard at a time.
- The commit's collision check no longer rescans the batch for each claim
  (it was quadratic in the batch size).

Committed claims are no longer lost when concurrent sessions commit to a
shard that seals. A seal truncated the shard's tail file while another
session's batch was flushed there but not yet published. That batch was not
in the new block, the next checkpoint counted it as resident, and a reopen
dropped it. The full HITOS IFC model (1.1M claims) written by four sessions
lost 1,820 claims this way. Seal now writes flushed, unpublished batches back
to the tail and syncs it.

Commits no longer slow down as sessions pile up (D-050-45). Committing
10,000 claims, each in its own session, takes 17 s instead of 59 s, and
the per-commit cost stays flat at about 2 ms (30,000 take 59 s) instead of
growing with every session ever opened.

- Finished sessions fold out of the version vector. A vector names only
  the sessions open when it was captured, and every finished session below
  `folded_below` is admitted in full. Session watermark memory follows the
  open sessions too.
- **Breaking:** `VersionVector` is no longer a tuple struct. Use `new`,
  `from_sessions`, `insert`, `raise`, `remove`, `get`, `admits`, `iter`,
  `sessions`, `encode_into` and `decode_from`. `FrameVersionPin` is now
  `VersionVector`, so a pin admits folded sessions.
- The commit log is v3 (`IDB_CMT4`); open converts v1 and v2 logs. A build
  from before this change refuses a v3 log. Vector bytes with nothing
  folded are unchanged, so snapshots, the index floor, the wire format and
  reader cursors written before still read.
- Two per-claim costs are gone from the derivation bus: a discarded
  `claim_in_delta` check against a freshly built minimum vector, and the
  outstanding-revision count, which walked every session and is now one
  atomic.

Memory per claim falls from 7.4 KB to 3.1 KB (`memory_gate`, Linux).

- `Claim` is one `Arc` around its body, with endpoints and payload as
  shared slices, so a clone is a refcount bump. The tail, segments, latest
  map, feed and snapshots each held a deep copy. `Kind` and `Role` are
  `Arc<str>`. The public API is unchanged.
- Index row lists spill to a persistent vector past 64 rows, so a commit
  that touches a hub node, a hot chart key or a long judgment list appends
  in O(log n) instead of copying the whole list.
- `memory_gate`'s baseline is re-recorded at 3,054 bytes per claim.

Low-priority fixes from the audit.

- The `testing_*` fault-injection hooks on `Database` need the new
  `fault-injection` feature. They could switch durability off from
  production code (L1).
- `ShardQueue::enqueue_batch` and `IoCommand::WriteBatch` are removed; they
  had no callers. A hold or seal command that ends a write group is now
  handled on the shard worker's next turn instead of stopping the worker
  (L2).
- `merge_claims` with an empty batch does nothing (L3).
- `Database::insert_legacy_many` inserts many legacy payloads with one
  checkpoint; `insert_legacy` still checkpoints per call (L4).
- A tail segment holds at most `u32::MAX` claims, so its id map offsets
  never saturate (L8).
- `scripts/check.sh --ci` runs in the new `core` workflow (L7).

Absence vocabulary (D-050-36 to D-050-38).

- Renames, wire format unchanged (D-050-38): module `void` is `presence`;
  `Presence::Void` is `Presence::Silent`, `Presence::Tombstoned` is
  `Presence::Buried`; `VoidOr` is `SilentOr` (variant `Silent`);
  `VoidState::is_void` is `SilentState::is_silent`. `void` and `VoidOr`
  remain as deprecated names. `Presence` is `#[non_exhaustive]` and gains
  `is_silent`, `is_buried`, `is_present` and `claim`.
- `Database::presence_in` and `LiveView::presence` give silent, buried or
  present under a `ReadView`. New `Standing` is presence without the claim;
  the incidence index uses it instead of `Option<RevisionId>` (D-050-39).
- Claim codec version 2 adds the absence extension; claims without it are
  still version 1 (D-050-40 to D-050-42).
- Headstones: `BurialReason`, `Headstone`, `Claim::with_burial`,
  `Claim::burial_reason`, `InfiniteDb::bury`. Exhumation: `Exhumation`,
  `Claim::with_exhumation`, `InfiniteDb::exhume` (D-050-40).
- `PayloadState` (value, pending, blank) and `Presence::Empty` (D-050-41).
- Denials (`Claim::with_denied`, `Presence::Denied`) and `WorldValidity`
  with `Claim::ended_at_ms` (D-050-42). Server presence tags 3 and 4.
- New `ValidateError` variants for the absence fields.
- `SilentOr<bool>` gains Kleene `and`, `or` and `not`; `SilencePolicy` and
  `presence::aggregate` fold with a named silence policy (D-050-43).
- `OpenOptions::capacity_bytes`, `Database::space` and `SpaceReport`
  (allotted, used, void); `EngineError::CapacityFull` (D-050-44).
- `catalog::Allocation` (`Shared` or `Exclusive`) on `ScopeEntry`;
  `EngineError::SlotOccupied` (D-050-44).

- `CompactionPolicy::LatestOnly` is removed and the enum is
  `#[non_exhaustive]`. Compaction keeps every revision (D-050-36).
- Storage keeps a tombstone's history while indexes may prune emptied
  cells; presence questions go to storage (D-050-37).

Fixes from audit M6 to M9.

- Blocks end with a blake3 checksum trailer, and every count in a block is
  bounded by the bytes left (M6, D-050-34). A bad block is quarantined
  instead of failing the open; `Database::quarantined_blocks` lists it.
  Blocks written before this still read. `block_codec::load_shard_blocks`
  now returns `ShardBlocks`.
- `merge_branch` commits through its own session, and `merge_claims`
  records a commit per source session (M7, D-050-35).
- Collisions are computed against the published view, so two commits
  racing on one id cannot both miss each other.
  `IntentCommitOutcome::superseded` lists ids whose committed value was
  already older than the latest (M8, D-050-33).
- Committing to an id with a long history no longer copies that history
  (M9). `ShardView::revisions` holds a `RevisionList`: a plain list up to
  64 rows, then a persistent vector with an O(log n) append. Appends take
  the in-order fast path, a large intent is grouped by id once, and block
  lookup is a binary search. Memory per claim is unchanged. The remaining
  per-commit cost on a hot id is the collision report, which lists every
  earlier revision.
- Chart indexes skip a key whose lane count differs from the chart's
  instead of panicking (with vkey M3).

Durability fixes from audit H1 to H5.

- The shard count is recorded in `meta/shard_count.bin` and fixed at
  creation (H1, D-050-29). Opening with another `shard_count` fails with
  `StorageError::ShardCountMismatch` instead of hiding claims.
- A crash between compaction's merged block and its deletes no longer
  doubles history (H2, D-050-30). Opening a shard keeps each claim from its
  newest block and deletes blocks a newer one fully covers.
- A failure after a commit's WAL fsync returns
  `EngineError::CommittedWithError`; `EngineError::is_committed` says reopen
  admits it, so do not retry (H3, D-050-31). A failed tail flush releases
  every shard's held batch and truncates its torn bytes.
- A torn session WAL frame ends replay at that frame instead of quarantining
  the whole log (H4, D-050-32). The log as found is kept as
  `sessions/{id}.wal.torn`, and `Database::torn_session_wals` reports it.
- Every create, rename, and unlink the engine relies on fsyncs its parent
  directory, and three files that were rewritten in place now go through a
  tmp file and rename (H5, D-050-28).

A crash after an automatic seal no longer leaves a database that refuses
to open (audit C2, D-050-26). `meta/checkpoint.bin` is now version 2 and
records each shard's next block number. A block sealed after the
checkpoint lifts that shard's tail-length floor. Version 1 records still
load. A seal fsyncs the block directory before it truncates the tail.
Automatic seals run after a commit's publish, and a failed seal is reported
by `checkpoint_health` instead of failing the commit.

Live reads across shards see each intent entirely or not at all (audit C3,
D-050-27). An intent that spans shards publishes under a short exclusive
gate. `Database::live_view` and `InfiniteDb::live_view` return a `LiveView`,
one picture of every shard with `fetch_latest`, `fetch`, `history`,
`live_ids`, `find_by_tag`, and `query`. `live_ids`, `find_by_tag`, and
`query` with `ReadView::Live` read through one `LiveView`.

The `server` feature is hardened against hostile clients (audit C1).

- Every element count in a request, a response, a claim, or a vector key is
  checked against the bytes left before anything is allocated. A short frame
  that claimed billions of elements used to abort the process.
- A frame's buffer grows with the bytes that arrive, so an announced 64 MiB
  frame that never arrives costs nothing.
- `ServerConfig::idle_timeout` (default 300 s) closes a connection that does
  not finish a request, or does not read a response, in time. Its slot goes
  back to the pool.
- The server takes a connection slot before `accept`, and a failed `accept`
  (for example EMFILE) is retried instead of ending `run`.
- Opt-in token auth: `ServerConfig::auth` holds a `TokenAuth` that maps each
  token to grants. A connection then answers only `Ping` until a `Hello` with
  a known token arrives. A wrong token closes the connection. Tokens are kept
  as blake3 digests and `AuthToken`'s `Debug` does not print them.

### Breaking

- `StorageError` gains `ShardCountMismatch` and `EngineError` gains
  `CommittedWithError`. Exhaustive matches need the new arms. A database
  opened with a `shard_count` other than its recorded one now fails to open.
- `ShardQueue::sync` returns `(tail length, next block number)`.
- `CheckpointRecord` gains `blocks`.
- `Request` gains `Hello { token }` (wire tag 14) and `Response` gains
  `Welcome` (wire tag 11). Exhaustive matches need the new arms.
- `ServerConfig` gains `idle_timeout` and `auth`. Struct literals need
  `..ServerConfig::default()`.

## 0.5.2 (not published; ships in 0.6.0)

Embedded `commit` fsyncs the session WAL once (feedback F-11, D-050-23).
Claim frames are buffered and written as one batch. Shard tails,
`commits.bin`, and `.retire` markers are fsynced at a checkpoint every 64
commits, and on seal, compact, and drop. Recovery rebuilds a lagging
`commits.bin` from the WAL. `incident` takes `kind: Option<&Kind>` and
reads a `(node, kind)` map (feedback F-12, D-050-24).
`live_ids`, `find_by_tag`, `query`, and sealed `fetch_latest` /
`revision_count` cost the scope or the id (feedback F-13, D-050-22).
Each shard view keeps live ids per scope, every id written in a scope,
and a per-id revision list. The tag key is `(scope, TagId, value)`.

A checkpoint is a barrier (D-050-25): it waits for in-flight commits and
truncates only committed WAL bytes. A failed WAL sync rolls back and keeps
the session pending. Torn unsynced shard tails no longer block open.
`meta/checkpoint.bin` records fsynced lengths. `commits.bin` records are
v2 with a checksum; open converts a v1 file. `checkpoint_health` reports a
checkpoint or post-publish commit-log failure. Shard view maps use
structural sharing so commit cost stays flat as the ledger grows.

### Breaking

- `InfiniteDb::incident` and `Database::incident` take `kind: Option<&Kind>`.
  Pass `None` for the previous unfiltered lookup.

Replication is not in this release. The two sync rows move to 0.5.3
(`docs/SYNC_0_5_3_LEDGER.md`).

## 0.5.1

A commit is visible all at once (D-050-21) and visible to every read when
`commit` returns (D-050-18, amended). Live index reads wait for published
batches. `IntentCommitOutcome` carries the committed `VersionVector` and is
`#[non_exhaustive]`.

New reads: `fetch_latest`, `revision_count`, `live_ids`, `find_by_tag`,
`history`, `cut_for_revision`, and `wait_indexes`. Latest-claim and tag
maps live on each shard view (D-050-22). `WriteSession::discard` drops a
pending intent and keeps the session.

### Breaking

- `query` and `query_cut` return the latest live revision of each id. A
  tombstone hides the id. The old scan of every non-tombstone revision is
  `query_revisions` and `query_cut_revisions`.
- `IntentCommitOutcome` gained `vector` and is `#[non_exhaustive]`.

Embedded session logs retire themselves (feedback F-1, D-050-20).
`commit` certifies the sealed and collision gates, certifies replication
when the policy is `NotApplicable`, and truncates the live WAL to its
header. `WriteSession::close` and the last drop delete a finished log and
its `.retire` marker. Open garbage-collects leftover session files and
leaves quarantined logs in place. `Required` replication still needs an
explicit replication mark before a log may be deleted.

Replication is not in this release. The two sync rows later moved to 0.5.3
(`docs/SYNC_0_5_3_LEDGER.md`).

## 0.5.0

A new core against the storage contract. For an application, 0.5.0 stores and
serves claims. It does not include the 0.4 place forest, zoom, higraph
interpretation, or sync. Those stay readers or a later release. crates.io's latest
`infinite-db` before this release is 0.4.0. Tag `v0.4.1` was not published
there. 0.4.1 stays on branch `0.4.x` at tag `v0.4.1`. There is no automatic
migration of a 0.4 directory.

Live index reads (`incident`, chart, judgments, `subscribe`) are eventually
consistent with `commit`. `fetch` is not. Seal for read-your-writes. See
D-050-18.

### Breaking

- **Identity.** `NodeId` is a random `u128`. It is not derived from a position.
  `RevisionId` is a hybrid logical clock. Session 0 remains the legacy
  embedding, and a legacy stamp orders before an HLC-era stamp.
- **Claim shape.** One claim type covers content, endpoints, place, chart,
  judgment, and error. Tags are an opaque varint map and are not part of the
  residence key `(id, revision)`. Payload is opaque except the reserved kinds
  `chart`, `place`, `judgment`, and `error`.
- **API.** The embedded handle is `InfiniteDb`. Monotone reads take a
  `ReadView`. `presence` and iteration by kind take a `&SealedCut`. There is
  no 0.4 compatibility wrapper. `IntentOperationKind::NexusTransfer` is gone.
- **Wire protocol.** Version byte 1, length-prefixed frames, hand-rolled
  encoding. Assert is invisible until Commit. Presence and IterateKind require
  a cut token issued on that connection.
- **Format.** On-disk format is V6 (`meta/format_version.bin`). Opening a V4
  or V5 directory returns `UnsupportedFormat` and does not create new
  directories.
- **Removed from storage.** The place forest, flow vectors, density, universe
  graph, and sync. Reader rows are listed in `docs/READERS_LEDGER.md`. The two
  sync rows are listed in `docs/SYNC_0_5_3_LEDGER.md`. Hilbert order lives only
  in `infinite-db-vkey` as `Order::Hilbert` and affects block order, not answers.
