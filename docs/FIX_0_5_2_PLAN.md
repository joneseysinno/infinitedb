# Fix plan: infinite-db 0.5.2 before publish

Audit of `5856cbe` ("Ship F-11 through F-13 as infinite-db 0.5.2"), 2026-12-19.
0.5.2 is not on crates.io and not tagged. Fix in place; the version stays
0.5.2. F-12 and F-13 are correct and are not touched except where named below.

Put this file at `docs/FIX_0_5_2_PLAN.md`. Work the phases in order. Each phase
ends green on the gate before the next starts.

## Rules for this work

- Gate after every phase: `cargo test --workspace`,
  `cargo clippy --workspace --all-targets -- -D warnings`, `scripts/check.sh`.
- Never weaken, delete, or `#[ignore]` an existing test to make a phase pass.
  If an existing test encodes the bug, change it and say why in the commit.
- The `ReplicationGatePolicy::Required` path keeps its 0.5.1 behaviour: shard
  and `commits.bin` fsync per commit, WAL truncate on commit. Do not route it
  through the new checkpoint code.
- The one-WAL-fsync-per-embedded-commit goal of F-11 stays. No fix may add an
  fsync to the embedded commit path. Fsyncs added to the checkpoint are fine.
- On-disk compatibility: a 0.5.1 data directory must still open. Shard log
  format does not change. `commits.bin` may gain a v2 record format only as
  described in S6.
- AJ develops on Windows. Anything touching files must work there (no
  directory fsync on Windows; `std::fs::rename` over an existing file is fine).
- One commit per phase. Commit message names the item ids (B1, S3, …).

## Item index

| id | severity | summary | phase |
|---|---|---|---|
| B1 | blocker | Checkpoint truncate clears other sessions' uncommitted claim frames | 1 |
| B4 | blocker | Checkpoint races an in-flight commit; durable commit lost | 1 |
| B2 | blocker | WAL sync failure in `commit` resurrects the failed commit later | 2 |
| B3 | blocker | Torn unsynced shard tail makes `open` fail | 3 |
| S1 | should fix | `commit` can return `Err` after it is durable and visible | 4 |
| S2 | should fix | `hold_unpublished` leaks on error paths | 4 |
| S3 | should fix | `gc_checkpointed_logs` deletes logs it failed to read | 4 |
| S4 | should fix | `commit_log::rewrite` is not atomic | 4 |
| S6 | should fix | `commits.bin` records have no checksum | 4 |
| S7 | note | `commit_seq` order vs `commits.bin` order; dropped-session intent record | 4 (docs) |
| S5 | should fix | Commit cost is O(shard size) from full map clones in `refresh_ids` | 5 |

---

## Phase 0: land the reproductions

Add the four audit files to `crates/infinite-db/tests/`:

- `audit_052.rs`: B1 (`checkpoint_from_another_session_wipes_buffered_claim_frames`,
  `seal_between_assert_and_commit_in_one_session_loses_the_commit`) and a
  control (`same_scenario_without_interleaving_survives`).
- `audit_052_sync_fail.rs`: B2 (`a_failed_commit_comes_back_with_the_next_one`).
  Keep it its own test binary; the injection flag is process-global.
- `audit_052_torn.rs`: B3 (`torn_unsynced_shard_tail_blocks_open`).
- `audit_052_scale.rs`: S5 bench, `#[ignore]`.

Rename to fit the tree: `crash_checkpoint.rs`, `commit_sync_failure.rs`,
`torn_tail.rs`, and fold the scale bench into `scale_gate.rs` (or keep it
separate if `scale_gate.rs` runs by default).

Do not mark them `#[should_panic]`. Commit them as they are, with
`#[ignore = "B1, fixed in phase 1"]` (B2: phase 2, B3: phase 3) so the branch
stays green, and remove each ignore in the phase that fixes it. No ignore
from this list survives to the end.

### Crash-simulation helper (used by every later test)

The tests currently simulate power loss by restoring shard lengths captured
right after a checkpoint. Phase 3 adds `meta/checkpoint.bin`, which records
exactly those lengths. Add to `tests/common/crash.rs` (or a `testing` module):

```rust
/// Drop every byte that a checkpoint has not fsynced: shard tails past
/// their checkpointed length and `commits.bin` past its checkpointed length.
pub fn lose_unsynced(root: &Path);
```

Until phase 3 lands, implement it with lengths captured by the test, as the
audit files do. After phase 3, read them from `meta/checkpoint.bin`.

---

## Phase 1: checkpoint is a barrier and truncates only committed bytes (B1, B4)

### B1 cause

`SessionWalStore::truncate_live_wals` calls `SessionWalWriter::truncate_to(HEADER_LEN)`
on every live, non-held session. Since 0.5.2 `truncate_to` also does
`self.pending.clear()`. `append_wal` (from `Database::append_claim`, i.e. every
`assert_claim`) puts claim frames in `pending` until commit. A checkpoint
between `assert_claim` and `commit` therefore erases the claim frames; the
later commit writes an intent frame with no claims before it. Shards are not
fsynced, so a crash before the next checkpoint loses an `Ok` commit. One
session is enough: `assert_claim`, `seal()`, `commit`.

Checkpoint callers: `maybe_checkpoint` (every `checkpoint_commits`), `seal`,
`compact`, `insert_legacy`, `seal_vector` (so `db.read().seal(..)` and
`InfiniteDb::seal`), `Drop for Database`, and the explicit `checkpoint()`.

### B1 fix

In `session_wal.rs`:

1. Add `SessionWalWriter::truncate_committed_keep_pending(&mut self) -> io::Result<()>`.
   It sets the file length to `HEADER_LEN`, sets `committed_len = HEADER_LEN`,
   writes the header, and leaves `pending` and `pending_bytes` alone. Pending
   frames are only in memory (append no longer touches the file), so nothing
   on disk past the header belongs to them.
2. Leave `truncate_to` as is for its current callers (recovery, `Required`
   `truncate_committed_wal`, `truncate_uncommitted` / `discard`), which really
   do mean "drop the pending batch too". Add a doc comment on each saying
   which one clears pending.
3. `SessionWalStore::truncate_live_wals` calls the new method.

Check every other caller of `truncate_to` for the same mistake:
`SessionInner::truncate_committed_wal` (Required path, runs inside that
session's own commit after its pending batch was consumed, so clearing is
correct there), recovery in `open.rs` (no live pending, correct).

### B4 cause

`Database::checkpoint` takes no lock. `hold_unpublished(session)` is set only
after `append_intent` + `sync_wal`, and released at the end of
`finish_commit`. Two interleavings lose a durable commit C:

- C fsyncs its WAL. Before C calls `hold_unpublished`, a checkpoint truncates
  C's WAL. C then writes its shard tail without fsync. Crash: gone.
- A checkpoint fsyncs shards. C writes its shard tail, appends `commits.bin`,
  and releases its hold. The checkpoint then truncates C's WAL (and
  `gc_checkpointed_logs` deletes a dropped session's log the same way). C's
  shard bytes came after the shard fsync. Crash: gone.

### B4 fix: a commit gate

In `write.rs`, add to `Database`:

```rust
/// Embedded commits hold this shared from WAL append through publish and
/// commit-log append. A checkpoint holds it exclusive, so every commit it
/// truncates the WAL of is already in the shard tails it fsynced (D-050-25).
commit_gate: RwLock<()>,
```

- `commit` and `commit_session_intent`: take `commit_gate.read()` before
  `append_intent` and hold it until after `record_commit` and
  `release_unpublished`. Drop the guard **before** `maybe_checkpoint()`.
  `std::sync::RwLock` is not re-entrant; calling `checkpoint()` while holding
  the read guard deadlocks.
- `checkpoint`: take `commit_gate.write()` for the whole body (shard sync,
  `commits.sync`, `persist_markers`, `truncate_live_wals`,
  `gc_checkpointed_logs`, reset `since_checkpoint`).
- `insert_legacy`: it appends to a shard and calls `record_commit`; take the
  read guard around that, release, then checkpoint.
- Only the embedded policy takes the gate. `Required` returns early from
  `checkpoint` already; do not make `Required` commits contend on it.
- Use `lock_audit` helpers (`unwrap_read`, `unwrap_write`) like the rest of
  the crate, so `lock_gate.rs` keeps counting.
- Lock order is gate → session writer mutex everywhere: checkpoint takes the
  gate then each writer in `truncate_live_wals`; commit takes the gate then
  its own writer. `assert_claim` takes only the writer mutex. Write that
  order in a comment next to `commit_gate`.

With the gate, `hold_unpublished` / `is_held` are no longer needed for
correctness of `truncate_live_wals` and `gc_checkpointed_logs`. Keep them for
one release as a second guard, but S2 still applies.

Starvation note: std `RwLock` on Windows (SRW lock) and Linux (futex) does
not guarantee writer preference. A checkpoint under a steady stream of
commits can wait. Acceptable: checkpoints are rare, and a waiting checkpoint
only delays durability of shard tails, never a commit. Do not add a
writer-preferring lock crate for this.

### Phase 1 tests

- Phase 0 B1 tests pass.
- New deterministic interleaving test for B4. Add a test-only hook:

  ```rust
  #[doc(hidden)]
  pub fn testing_on_commit_stage(&self, hook: impl Fn(CommitStage) + Send + Sync + 'static);
  pub enum CommitStage { AfterWalSync, AfterPublish, AfterRecordCommit }
  ```

  The hook runs inside `commit` at each stage. The test's hook spawns a thread
  that calls `db.checkpoint()` and waits up to 100 ms for it. With the gate,
  the checkpoint must block until commit returns (assert it did not finish
  inside the hook). Then skip further checkpoints, drop, `lose_unsynced`,
  reopen, assert the claim is there. Run it once per stage.
- A threaded stress test: 4 writer threads, 500 commits each,
  `checkpoint_commits = 3`, a fifth thread calling `seal()` in a loop. After
  join: `lose_unsynced`, reopen, every committed id present. `#[ignore]` if
  it takes over 5 s in debug; it must run in CI release.
- `lock_gate.rs` still passes; update expected acquisition counts if it
  counts per-commit locks, with a comment naming D-050-25.

---

## Phase 2: a failed WAL sync leaves the session as it was (B2)

### Cause

`Database::commit` does `take_pending()` first, then `append_intent`, then
`sync_wal`. If `sync_wal` fails, the session's pending claims are gone, but
the writer's `pending` buffer still holds the claim frames and the intent.
The next successful `sync_group` on that session writes them. Reopen then
admits a commit that returned `Err` and was never visible live. 0.5.1 did not
do this (it synced before taking pending).

Also, `sync_group` advances `committed_len` and writes the header **before**
`sync_all`. A failed `sync_all` leaves the in-memory boundary advanced.

### Fix

In `session_wal.rs`, make `sync_group` transactional:

1. Remember `start_len = committed_len` and the file length.
2. Write `pending`, write the header with `start_len + pending_bytes`,
   `sync_all`.
3. On success: `committed_len += pending_bytes`, clear `pending`,
   `pending_bytes = 0`.
4. On any error: roll the file back with `set_len(start_len)`, rewrite the
   header with `start_len`, and `sync_all`. Leave `pending`, `pending_bytes`
   and `committed_len` exactly as they were before the call, so the batch can
   be retried or trimmed with `rollback_to` (below). If the rollback itself
   fails, set `poisoned: bool` on the writer and return the original error.

Split the batch so the caller can undo just the intent frame:

- Add `SessionWalWriter::mark(&self) -> PendingMark` (current
  `pending.len()`, `pending_bytes`) and `rollback_to(&mut self, PendingMark)`.

In `write.rs`, reorder `Database::commit`:

```text
gate = commit_gate.read()                       (phase 1)
checkpoint = session.peek_checkpoint()?          // build, do not take
seq = next_commit_seq.fetch_add(1)
mark = session.wal_mark()
session.append_intent(&checkpoint.with_commit_seq(seq))?
if let Err(e) = session.sync_wal() {
    session.wal_rollback_to(mark)               // drop only the intent frame
    return Err(e)                                // pending claims still in session
}
(checkpoint, claims) = session.take_pending()?   // only after durable
hold, finish_commit(...)
```

- Add `WriteSession::peek_checkpoint()` that calls `build_checkpoint()`
  without mutating state. `take_pending` keeps its current body.
- A consumed `commit_seq` after a failed sync is fine (gaps are allowed; see
  S7). Say so in a comment.
- If the writer is poisoned, every later `append_wal`, `append_intent`, and
  `sync_wal` on that session returns `EngineError::Io("session WAL poisoned
  after failed sync; open a new session")`. `discard` still works and drops
  pending. Document that the last intent of a poisoned session may or may
  not be admitted on reopen (the bytes may have reached the disk before the
  failed fsync). This matches D-050-21's "recovery finishes the intent from
  the checkpoint".
- Apply the same reorder to `commit_session_intent` (the two-step
  `sync_session_wal` + `commit_session_intent` path still used by tests and
  by `Required`): it already syncs first; check that its intent sync failure
  also rolls back the intent frame.
- Real I/O errors need a hook beyond `TEST_FAIL_SESSION_WAL_SYNC` (which
  fails before any write). Add `TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE` that
  fails after `write_all` and the header write, just before `sync_all`, so
  the rollback path is exercised.

### Phase 2 tests

- `a_failed_commit_comes_back_with_the_next_one` passes, for both injection
  points.
- After a failed commit, `db.commit(&s)` again (no new claims) succeeds and
  publishes the original claims: retry works.
- After a failed commit, `s.discard()` then commit of new claims: reopen has
  only the new claims.
- Poisoned writer: inject a failing rollback (third test flag), assert the
  session refuses further appends and `discard` succeeds.

---

## Phase 3: torn shard tails do not block open (B3)

### Cause

`write_queue::load_shard` breaks only on EOF while reading the 4-byte length.
A short payload (`read_exact` on `buf`) returns `Err`, and a zero-filled
region (length 0 → `decode_claim(&[])`) returns `InvalidData`. Both abort
`recover`. With shard tails unsynced between checkpoints, a torn or
zero-filled tail is a normal crash outcome, and the WAL still holds every
claim past the last checkpoint.

### Fix: a checkpoint record of synced lengths

Do not add per-record checksums to shard logs (format change). Instead:

1. New file `meta/checkpoint.bin`: magic, then per shard
   `(index: u16, synced_len: u64)`, then a blake3 of the body. Written by
   `Database::checkpoint` **after** every `shard.sync()` succeeds (get the
   length from the I/O thread: extend `IoCommand::Sync` to return the tail
   length it synced). Write to `checkpoint.bin.tmp`, `sync_all`, rename over
   `checkpoint.bin`. No directory fsync on Windows; on Unix fsync `meta/`.
2. `load_shard` becomes `load_shard_tolerant(path, synced_len: Option<u64>)
   -> io::Result<(Vec<Claim>, u64 /* valid_len */)>`:
   - Decode records in order. Stop at the first record that is incomplete,
     has length 0, or fails `decode_claim`.
   - If the stop offset is `>= synced_len` (or there is no checkpoint file,
     meaning a 0.5.1 directory or a crash before the first checkpoint), it is
     a torn tail: return what decoded and `valid_len = stop offset`.
   - If the stop offset is `< synced_len`, bytes that a checkpoint fsynced
     are bad: return `InvalidData("shard {index} corrupt below its
     checkpointed length")`. This is real corruption and must not be
     silently dropped.
3. In `open.rs::recover`, after loading each tail, if `valid_len < file len`,
   truncate the shard file to `valid_len` **before** `append_claims` writes
   the WAL-recovered claims to it. Otherwise recovered claims land after
   garbage and the next open fails again.
4. Missing `checkpoint.bin` with a 0.5.1 directory: 0.5.1 fsynced every tail
   append, so treat the whole file as "torn tail allowed" only past the last
   decodable record; same code path, `synced_len = None`.
5. Write `checkpoint.bin` once at the end of `recover` too (shards were
   fsynced by `append_claims`), so the first crash after an open has a
   correct floor.

This also gives tests an exact `lose_unsynced`: truncate each shard to its
`synced_len`. Switch the helper from phase 0 to read it.

### Phase 3 tests

- `torn_unsynced_shard_tail_blocks_open` passes, and the claim is present
  after reopen (recovered from the WAL).
- Zero-filled tail: extend a shard file by 4 KiB of zeros after a commit,
  reopen, claim present, file truncated back.
- Corruption below `synced_len`: flip a byte inside a checkpointed record,
  reopen returns the corruption error.
- 0.5.1-shaped directory (no `checkpoint.bin`) opens: write a directory with
  this crate, delete `meta/checkpoint.bin`, reopen. Shard format is
  unchanged, so this stands in for a real 0.5.1 directory.

---

## Phase 4: commit outcome and file hygiene (S1, S2, S3, S4, S6, S7)

### S1 `commit` returns `Err` after it is durable and visible

`finish_commit` ends with `self.maybe_checkpoint()?` and earlier
`self.record_commit(..)?`, both after publish. A caller that retries on `Err`
writes twice.

- `maybe_checkpoint` failure: do not propagate. Store it in
  `last_checkpoint_error: Mutex<Option<String>>`, leave `since_checkpoint`
  unreset so the next commit retries, and expose
  `Database::checkpoint_health() -> Option<String>` (and on `InfiniteDb`).
  Explicit `checkpoint()`, `seal()`, `compact()`, and `close` still return
  the error.
- `record_commit` failure after publish on the embedded profile: the commit
  is durable through the WAL and recovery rebuilds `commits.bin` from it
  (D-050-23). Treat it like a checkpoint failure: record, do not fail the
  commit, and force the next checkpoint to `commit_log::rewrite` from the
  WALs it is about to truncate. Until that rewrite, `cut_for_revision` for
  that commit returns `None`; document it.
- `Required` keeps propagating both errors (its contract is per-commit
  durability of every file).
- Rule written in `IntentCommitOutcome` docs: `Ok` means durable and
  visible; `Err` means not visible now, and admitted on reopen only for a
  poisoned session (phase 2).

### S2 hold leaks on error paths

Replace `hold_unpublished` / `release_unpublished` pairs with an RAII guard
`UnpublishedHold<'a>` returned by `store.hold_unpublished(id)` that releases
on drop. Covers the `publish_intent` and `record_commit` `?` returns.

### S3 gc deletes unreadable logs

In `SessionWalStore::gc_checkpointed_logs`, `reader...unwrap_or_default()`
turns a read error into "empty, finished, delete". Change to: on error, skip
the file and record the error (same `checkpoint_health` slot). Only delete
when frames were read and the last is an intent or the log holds only the
header.

### S4 `commit_log::rewrite` is not atomic

`fs::write(&path, bytes)` truncates `commits.bin` first. A crash during the
recovery rewrite loses the as-of history of every already-checkpointed
commit, which no WAL holds any more.

- Write `commits.bin.tmp`, `sync_all`, `fs::rename` over `commits.bin`, fsync
  `meta/` on Unix.
- On open, if `commits.bin.tmp` exists, delete it (an interrupted rewrite;
  the old file is intact).
- The `CommitLog` worker opens its file handle after recovery, so the rename
  happens before the handle exists. Assert that order in a comment.

### S6 `commits.bin` records have no checksum

Unsynced appends can leave zero-filled extents; 40 zero bytes decode as a
valid session-0 record with zero revisions.

- New record framing v2: `len: u32`, body, `blake3[..8]`. New magic
  `IDBCOMMIT2` (pick a byte string matching the existing `MAGIC` style).
- Reader accepts v1 (current) and v2 files. A v2 reader stops at the first
  record that is short or fails its checksum, like the WAL reader.
- On open, a v1 file is converted by the atomic rewrite from S4. New files
  are v2.
- Checkpoint writes the synced `commits.bin` length into `checkpoint.bin`
  (phase 3 file) so a bad record below that length is reported as
  corruption, as for shards.

### S7 documentation only

- `commit_seq` is taken before the WAL sync; `commits.bin` is appended in
  publish order. Under concurrent commits a rebuilt `commits.bin` can order
  two concurrent commits differently than the live file did. Document in
  D-050-23: as-of order between commits that overlapped in time is the
  `commit_seq` order after a crash and the publish order before it; both
  are valid serializations. Gaps in `commit_seq` are allowed.
- A dropped session's uncommitted claims are only in memory since 0.5.2, so
  reopen no longer records `InterruptedSessionIntent` for them. Document in
  D-050-20. `InterruptedSessionIntent` now means "claim frames reached a
  synced WAL without their intent", which only `Required` and the
  two-step `sync_session_wal` path can produce.

### Phase 4 tests

- S1: inject a checkpoint failure (`testing_fail_next_checkpoint`), commit
  returns `Ok`, `checkpoint_health()` is `Some`, next commit clears it.
- S2: `testing_fail_next_shard_hold`, then a checkpoint truncates that
  session's WAL (hold released).
- S3: make a dead session's log unreadable (corrupt checksum), checkpoint,
  file still there.
- S4: simulate a crash mid-rewrite (write a `commits.bin.tmp`, leave the old
  file), reopen, history intact, tmp gone.
- S6: append 4 KiB of zeros to `commits.bin`, reopen, record count
  unchanged; open a v1 fixture, it converts to v2.

---

## Phase 5: commit cost stops growing with the ledger (S5)

### Cause

`ShardViewHandle::append_segment` → `refresh_ids` clones every derived map
in full on each publish: `latest` (with payloads), `since_tombstone`,
`revision_total`, `tags`, and the new `live_by_scope`, `ids_by_scope`,
`revisions`. Measured in a Linux container, commit p50 with 200-byte
payloads:

| ids | 0.5.1 | 0.5.2 |
|---|---|---|
| 1k | 5.1 ms | 0.26 ms |
| 10k | 5.8 ms | 0.70 ms |
| 100k | 9.5 ms | 6.4 ms |

About 62 µs per 1k ids in 0.5.2 (44 in 0.5.1). Past ~10k ids it is most of a
commit.

### Fix

- Switch those `ShardView` fields from `Arc<HashMap<..>>` to `imbl::HashMap`
  (already a dependency, used by the incidence index). The inner sets
  (`HashSet<NodeId>` values in `tags`, `live_by_scope`, `ids_by_scope`)
  become `imbl::HashSet`. `revisions` values stay `Vec<RevisionMeta>` but
  wrapped in `Arc` so updating one id clones one vec.
- `refresh_ids` then does `let mut maps = next.clone()` (O(1) structural
  share) and mutates only the touched ids.
- `derive_maps` (open and seal/compact rebuild) can build `std` maps and
  convert once, or build `imbl` directly; measure, pick the faster.
- Read paths are unchanged in shape (`get`, iteration). `imbl` lookups are
  slower than `std` by a constant; re-run the F-13 numbers below.

### Phase 5 tests and gate

- `audit_052_scale` (or its `scale_gate.rs` home) asserts commit p50 at 100k
  ids is at most 2× the p50 at 1k ids, release build only. Make it run in
  CI release; skip in debug with a clear message.
- Re-measure and record in `docs/feedback.md` under F-11 and F-13, Windows
  release: commit p50 fresh id, commit p50 at 100k ids, `live_ids` of a
  one-record scope, sealed `fetch_latest` of a 400-revision id. The F-13
  targets (µs-level `live_ids`, sub-µs sealed `fetch_latest`) must hold.

---

## Phase 6: documents

- `SEMANTICS.md`:
  - New **D-050-25 — Checkpoint is a barrier**: the commit gate, lock order,
    truncate-committed-keep-pending, `checkpoint.bin`, torn-tail rule
    (tolerated above the checkpointed length, corruption below it).
  - Amend D-050-23: a failed WAL sync rolls the intent back and keeps the
    session's pending claims; poisoned sessions; `commit` never returns `Err`
    after publish on the embedded profile; checkpoint failures surface
    through `checkpoint_health`; S7 ordering note.
  - Amend D-050-20 for the S7 interrupted-intent note.
- `CHANGELOG.md` 0.5.2: add the gate, rollback, torn-tail tolerance,
  `checkpoint.bin`, `commits.bin` v2 (with automatic conversion), and
  `checkpoint_health`. Under **Breaking**, nothing new unless an API
  signature changed.
- `README.md` (crate and workspace): one sentence that a commit that returns
  `Ok` survives power loss, and a commit that returns `Err` is not admitted
  later.
- `docs/from_0_4.md`: update the embedded-profile paragraph if wording
  about checkpoints changed.
- `docs/feedback.md`: under F-11 add "Audit 2026-12-19 found B1–B4; fixed
  before publish" with one line each.

## Done when

- All phase tests pass, the three audit reproductions pass unmodified apart
  from the rename, no test is ignored that was not ignored at `5856cbe`
  (except release-only benches with a reason).
- `cargo test --workspace`, clippy `-D warnings`, `scripts/check.sh` green.
- Embedded commit still makes exactly one fsync: add a test that counts
  `sync_all` calls through a test counter in `SessionWalWriter`,
  `ShardState::flush_held`, and `CommitLog`, and asserts 1 per commit and
  0 extra outside checkpoints.
- Windows release numbers recorded in `docs/feedback.md`.
