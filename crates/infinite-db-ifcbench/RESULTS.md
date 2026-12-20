# Results: HITOS hospital model

Recorded 2026-12-20 with `ifcbench` at this commit.

- **File:** `HITOS_070308.ifc` from opensourceBIM/TestFiles. 64 MB, IFC2X3,
  an ArchiCAD 11 export of a hospital. 1,100,318 instances, 123 types,
  2.2 million references, 7 storeys. Only 40,199 instances (3.7%) are rooted
  objects with a GlobalId. The rest is geometry: 270k points, 114k faces,
  114k poly loops, and 137k property values.
- **Machine:** a 4 vCPU cloud VM with 15 GB RAM and a virtual disk. No other
  load. These numbers compare cuts and settings with each other. They are not
  a hardware baseline.
- **Settings unless noted:** 8 shards, 1,000 claims per commit, one writer
  session, checkpoint every 64 commits, hashed ids, 20,000 samples per point
  read test.
- **Correctness:** every cut passed every check. Every point read returned
  the written payload. Every reverse-reference lookup found its source. Every
  database reopened with every id. The STEP text rebuilt from a scan matched
  the source text byte for byte.

Parsing the 64 MB file takes about 0.3 s (3.5 million instances/s). Building
the 1.1 million claims takes about 0.7 s. All the time after that is
infinite-db.

## Rows routed by node, partition count per open (D-050-47)

Incidence rows now live in the partition of the node they index, so
`incident(x)` reads one partition, and `--index-partitions N` picks the
count. Full file, all kinds reverse-indexed, hashed ids. Every reopen
verified every claim. Single runs; repeating the 8-partition run moved
ingest by about 10% (36.3 s, then 40.5 s with 1 writer).

| index partitions | writers | ingest | commit p50 | index catch-up | reopen | incident p50 / p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 8, routed by claim (PR 10) | 1 | 45.6 s | 29.1 ms | 1.6 ms | 14.9 s | 15.0 µs / 28.0 ms |
| 8, routed by claim (PR 10) | 4 | 40.7 s | 109.8 ms | 19.8 ms | 14.7 s | 14.8 µs / 27.5 ms |
| 1 | 1 | 31.2 s | 17.7 ms | 372 ms | 18.1 s | |
| 1 | 4 | 30.8 s | 76.4 ms | 826 ms | 17.0 s | |
| 4 (one per CPU) | 1 | 37.5 s | 23.1 ms | 6.7 ms | 12.6 s | |
| 4 (one per CPU) | 4 | 30.7 s | 72.3 ms | 32.1 ms | 12.0 s | |
| 8 | 1 | 36.3 s | 22.8 ms | 1.0 µs | 12.6 s | 4.8 µs / 16.8 ms |
| 8 | 4 | 31.4 s | 75.8 ms | 1.5 µs | 12.2 s | 4.9 µs / 16.4 ms |
| 16 | 4 | 35.5 s | 87.2 ms | 1.7 ms | 13.9 s | |

- `incident` is back to its single-index speed (p50 4.8 µs) and its p99
  fell from 28 ms to 17 ms, because a read asks one partition.
- On this 4 vCPU machine the partition count barely moves ingest. With one
  partition the index falls behind (0.4 to 0.8 s of catch-up after the last
  commit), but commits don't wait for it, so ingest is not slower. More
  partitions shorten that catch-up and reopen (18 s to 12.5 s). The write
  path, not the index, sets the ingest time now.

## Lazy, per-shard, selective indexing (D-050-46)

Recorded after indexing moved behind the commit (commits no longer wait),
incidence split into one partition per shard, the shard publish phases were
pipelined, and a quadratic collision check was removed. Full file, 1.1M
claims, hashed ids. Every reopen verified every claim. The tables further
down are from before this change.

| reverse index | writers | ingest | claims/s | commit p50 | index catch-up | peak RSS | incident p50 |
|---|---:|---:|---:|---:|---:|---:|---:|
| before (one derive thread, commit waits) | 1 | 134.6 s | 8.2k | 109.3 ms | (commit waits) | 9.75 GiB | 5.4 µs |
| before | 4 | ~70 s | ~16k | | | | |
| all kinds | 1 | 45.6 s | 24.1k | 29.1 ms | 1.6 ms | 8.25 GiB | 15.0 µs |
| all kinds | 2 | 41.7 s | 26.4k | 51.8 ms | 1.9 ms | 8.25 GiB | |
| all kinds | 4 | 40.7 s | 27.1k | 109.8 ms | 19.8 ms | 12.0 GiB | 14.8 µs |
| `--reverse-index rooted` | 1 | 39.6 s | 27.8k | 21.5 ms | 1.5 µs | 7.11 GiB | 26.3 µs |
| `--reverse-index rooted` | 4 | 28.7 s | 38.4k | 62.7 ms | 1.4 ms | 10.7 GiB | 23.2 µs |

- One writer is now 3× faster, and the full file with a rooted-only reverse
  index and 4 writers is 4.7× faster than before.
- "Index catch-up" is how long the index needed after the last commit
  returned. It stays in milliseconds, so derivation keeps pace with the
  writers and is no longer the bottleneck.
- `rooted` builds node → claim rows only for the 3.7% of instances with a
  GlobalId (walls, spaces, relationships). Geometry edges still know their
  targets, because a claim's endpoints are its forward index. `incident`
  with a geometry kind returns `KindNotIndexed` instead of an empty answer.
- `incident` got slower at p50 (5 → 15 µs) because a node's rows now live
  in every partition and the read fans out to all 8. The rooted runs sample
  only rooted kinds, which are hubs with ~14k rows on average, so their p50
  is not comparable with the all-kinds rows.
- Writers still do not scale past 2. Every 1,000-claim batch touches all 8
  shards, and multi-shard publishes serialize on `publish_gate`; that is the
  most likely next limit, but it is not yet profiled. 4 writers also raise
  peak RSS to 12 GiB, which is close to this 15 GB machine's limit.

## Writes

| cut | claims | ingest | claims/s | commit p50 | commit p50, first → last tenth | disk B/claim | reopen |
|---|---:|---:|---:|---:|---:|---:|---:|
| pct:1 | 11,003 | 0.31 s | 35.1k | 25.7 ms | (12 commits) | 175 | 0.13 s |
| pct:10 | 110,032 | 6.1 s | 18.1k | 55.9 ms | 24 → 61 ms | 181 | 1.4 s |
| pct:25 | 275,080 | 20.5 s | 13.4k | 76.8 ms | 32 → 88 ms | 181 | 4.5 s |
| pct:50 | 550,159 | 56.7 s | 9.7k | 92.2 ms | 46 → 108 ms | 195 | 10.5 s |
| **all** | **1,100,318** | **134.6 s** | **8.2k** | **109.3 ms** | **56 → 125 ms** | **195** | **21.7 s** |
| rooted | 40,199 | 2.1 s | 19.0k | 48.4 ms | 20 → 69 ms | 328 | 0.7 s |
| resources | 1,060,119 | 124.0 s | 8.6k | 104.0 ms | 53 → 117 ms | 189 | 20.5 s |
| props | 166,387 | 8.6 s | 19.4k | 52.3 ms | 27 → 66 ms | 182 | 1.7 s |
| storey:largest (1.etg) | 466,647 | 36.8 s | 12.7k | 84.3 ms | 40 → 94 ms | 181 | 7.2 s |

- **Commit is the write cost.** Asserting 1,000 claims takes about 1.3 ms.
  Committing them takes 25 to 125 ms. Commit returns only after the
  derivation thread has applied the batch to the indexes
  (`note_indexed` → `wait_caught_up`, `write.rs:796`). Sampling the threads
  with gdb during a commit found the writer waiting there, or on the shard
  I/O threads, in nearly every sample. The derivation thread spends most of
  that time copying `imbl` B-tree leaves.
- **Commits slow down as the ledger fills.** The median commit is 2.2 to
  2.7 times slower in the last tenth of a run than in the first tenth. The
  `ifc_ingest` bench's own gate (90% fill ≤ 2 × 10% fill) would fail on this
  file from pct:10 up.
- **Disk is about 3.3 times the source.** 195 B per claim against 55 B of
  STEP text. `rooted` costs 328 B per claim because rooted objects carry
  more endpoints.
- **Memory is the hard limit.** Resident memory grew by 6.2 GiB for the
  full file, about 6 KB per claim, and the peak was 9.75 GiB. That is 160 times
  the file size. At this rate a model of about 1.5 million instances would fill this
  15 GB machine. The README's embedded trade-off, "the largest database is
  bounded by RAM", applies early for BIM data. (Peak RSS for the cuts after
  `all` is inflated by memory the allocator kept, so it is left out of the
  table.)
- **Reopen grows linearly,** about 20 µs per claim, because open rebuilds
  every derived map from every claim.

### Writer sessions (pct:25, 275k claims)

| sessions | ingest | claims/s | commit p50 | commit p99 |
|---:|---:|---:|---:|---:|
| 1 | 18.8 s | 14.6k | 70.0 ms | 122.9 ms |
| 2 | 9.1 s | 30.3k | 67.6 ms | 120.3 ms |
| 4 | 7.5 s | 36.7k | 103.0 ms | 236.7 ms |

On the full file, 4 sessions write in 67–72 s (15–16k claims/s), about
twice as fast as one session. That run found a data-loss bug: a shard seal
truncated its tail file while another session's flushed batch was still
unpublished, and 1,820 committed claims were missing after reopen. This PR
fixes it in `shard.rs`, and the 4-session runs at pct:50 and all now reopen
with every claim.

Two sessions double the throughput. Four sessions add only 20% more, and the commit p99 doubles. The likely
bottleneck is the single derivation thread that every commit waits for
(not profiled at 4 sessions).

### Batch size (pct:10, 110k claims)

| claims per commit | ingest | claims/s | commit p50 | per claim |
|---:|---:|---:|---:|---:|
| 100 | 10.4 s | 10.6k | 9.3 ms | 93 µs |
| 1,000 | 6.1 s | 18.1k | 55.9 ms | 56 µs |
| 10,000 | 5.1 s | 21.6k | 467 ms | 47 µs |

The WAL fsync is not the main cost. Going from 1,000 to 10,000 claims per
commit saves only 16% per claim. The cost scales with the number of claims,
which points at index derivation.

### Locality-friendly ids (`--ids sequential`)

Hashed ids scatter the 1.06 million non-rooted instances across the id
space. Every insert into an id-ordered persistent map then touches a
different leaf, and the first write to a leaf shared with the last published
snapshot copies it. With `--ids sequential` the id is a file-hash prefix in
the high 64 bits and `#n` in the low 64 bits, so instances that are
neighbours in the file are neighbours in every index:

| full file | hashed | sequential | change |
|---|---:|---:|---:|
| ingest | 134.6 s | 90.4 s | 1.49× faster |
| commit p50 | 109.3 ms | 69.2 ms | −37% |
| reopen | 21.7 s | 16.2 s | −25% |
| peak RSS | 9.75 GiB | 7.82 GiB | −20% |
| full scan | 1.30 s | 0.94 s | −28% |

Reads are unchanged. Commits still slow down as the ledger fills (2.06×),
because hub nodes and the incidence maps are shared by everything, but every
commit is cheaper. This costs the database nothing. It is a choice of how ids
are minted: a ULID-style "prefix plus sequence" id keeps the same
uniqueness and gets this locality. Rooted GlobalIds stay random either way.

## Reads

On the database each cut was written to, after the ingest, `ReadView::Live`
unless noted. p50 / p99 per call.

| read | pct:10 (110k) | pct:25 (275k) | storey (467k) | pct:50 (550k) | all (1.1M) |
|---|---:|---:|---:|---:|---:|
| `fetch_latest` by id | 0.9 / 1.8 µs | 1.3 / 2.2 µs | 1.3 / 2.2 µs | 1.5 / 2.5 µs | 1.6 / 2.6 µs |
| `fetch_latest`, 4 threads | 3.3 M/s | 3.1 M/s | 3.0 M/s | 2.2 M/s | 2.6 M/s |
| `find_by_tag` on `#n` | 2.6 / 6.2 µs | 3.1 / 7.1 µs | 3.7 / 10.1 µs | 4.0 / 9.7 µs | 4.5 / 11.1 µs |
| `incident` Head (who references x) | 2.9 µs / 1.9 ms | 3.7 µs / 3.9 ms | 4.3 µs / 13.4 ms | 4.6 µs / 15.6 ms | 5.4 µs / 44.0 ms |
| `live_ids` of the rarest kind (1 row) | 24 ms | 94 ms | 6 ms | 224 ms | 442 ms |
| `live_ids` IFCCARTESIANPOINT | 26 ms | 96 ms | 187 ms | 233 ms | 446 ms |
| `find_by_tag` storey (elements on 1 floor) | 0.07 ms | 0.11 ms | 1.0 ms | 0.70 ms | 1.16 ms |
| walk 1 floor over references | 42 ms, 50k claims | 149 ms, 135k | 345 ms, 302k | 326 ms, 243k | 432 ms, 302k |
| full `query` scan | 74 ms | 240 ms | 422 ms | 631 ms | 1.30 s |
| `seal` | 133 ms | 47 ms | 52 ms | 104 ms | 31 ms |
| `presence` at the sealed cut | 1.6 / 2.8 µs | 1.9 / 3.2 µs | 2.0 / 3.3 µs | **618 µs / 1.0 ms** | **756 µs / 1.2 ms** |
| `fetch_latest` at the sealed cut | 2.1 / 3.4 µs | 2.7 / 4.4 µs | 2.8 / 4.8 µs | **267 / 715 µs** | **302 / 815 µs** |

- **Point reads are fast and stay fast.** `fetch_latest` by id is 1 to 2 µs
  at every size, and it scales across threads to about 3 million reads/s.
- **Sealed reads fall off a cliff at about 524k claims: 300 times slower.**
  `presence` and sealed `fetch_latest` take 2 µs up to 467k claims and
  300 to 750 µs from 550k claims. The cliff is where each of the 8 shards
  passes `hot_segment_seal_threshold` (65,536 claims; 8 × 65,536 = 524,288)
  and seals its tail into a block. `shard_view::claims_for` and
  `shard_view::claim_at` then find an id in a sealed block by scanning the
  whole block linearly (`block.claims.iter().filter(|c| c.id() == id)`).
  Blocks are already sorted by `(chart key, id, revision)`, so a binary
  search over the block's non-place prefix would make this O(log n). The live
  `fetch_latest` path does not go through it, but `fetch`, `history`,
  `presence` and every sealed read do.
- **`live_ids` by kind is a scope scan.** Asking for a kind with one live
  claim costs the same as asking for one with 270k claims: about 0.4 µs per
  claim in the scope (442 ms on the full file). There is no kind index.
  The storey cut's 6 ms for its rarest kind is in scope 1, which is small.
- **Hub nodes make `incident` heavy-tailed.** The median is a few µs, but the
  shared owner-history, units and common directions are referenced by up to
  40,000 claims, so p99 reaches 44 ms. `rooted`, where nearly every claim
  references the one owner history, averages 14,000 rows per call.
- **A floor is a natural unit of work.** The storey tag finds the 9,565
  elements on 1.etg in about 1 ms. Walking everything they reach, 302k
  claims, takes about 0.4 s, at about 700k claims/s.

## Reproduce

```sh
cargo build --release -p infinite-db-ifcbench
B=target/release/ifcbench
F=HITOS_070308.ifc
$B bench $F --json hitos.json                                  # about 20 minutes
$B bench $F --cuts pct:25 --sessions 1,2,4 --no-reads
$B bench $F --cuts pct:10 --batch 100 --no-reads
$B bench $F --cuts pct:10 --batch 10000 --no-reads
$B bench $F --cuts all --ids sequential
```

## Streams of small commits (2026-12-20)

`bench --cuts pct:1 --sessions 1,4,8 --batch B --no-reads` on the same 4-vCPU
machine (ext4, fsync about 66 µs). 11,003 claims per run. Raw output:
`stream.txt` and `stream_b*.json` next to the other runs.

| claims per commit | 1 session | 4 sessions | 8 sessions | commit p50 (1 session) |
| --- | --- | --- | --- | --- |
| 1 | 2.2k/s | 3.2k/s | 1.6k/s | 371 µs |
| 10 | 11.8k/s | 17.2k/s | 9.5k/s | 718 µs |
| 100 | 40.3k/s | 62.9k/s | 55.9k/s | 2.17 ms |
| 1,000 | 102.3k/s | 144.5k/s | 123.2k/s | 7.85 ms |

A one-claim commit costs about 370 µs, about five fsyncs' worth, so a
stream of single claims is roughly 50 times slower than batches of 1,000.
More sessions help up to 4 (the core count) and then hurt. This is the
baseline for adaptive stream commits in the splittable-shards design note.

After D-050-49 (one-round-trip one-shard commits, queued commit records,
paced checkpoints), same runs:

| claims per commit | 1 session | 4 sessions | 8 sessions |
| --- | --- | --- | --- |
| 1 | 3.4k/s (was 2.2k) | 10.8k/s (was 3.2k) | 13.1k/s (was 1.6k) |
| 1,000 | 111.7k/s | 122.0k/s | 144.6k/s |

The lanes had not been scaling because of the fixed 64-commit checkpoint:
its cost grows with shards and sessions, so with one-claim commits it took
most of the wall time.


<<<<<<< HEAD
With a durability window (D-050-52), `--batch 1 --durability-window 5`,
same machine. Raw output: `stream_window.txt`.

| claims per commit | 1 session | 4 sessions | 8 sessions |
| --- | --- | --- | --- |
| 1, durable on return | 4.0k/s | 12.1k/s | 14.0k/s |
| 1, 5 ms window | 8.3k/s | 21.0k/s | 18.9k/s |
| 1,000, durable on return | 118.6k/s | 160.9k/s | |
| 1,000, 5 ms window | 130.6k/s | 154.5k/s | |

Commit p50 for one session drops from 211 µs to 92 µs. A probe with the
session-log fsync removed outright reached about the same rates, so the
window recovers nearly all of the flush cost. 8 sessions on 4 cores are
CPU bound either way.
=======
## Evictable sealed blocks (2026-12-20, D-050-51)

Full HITOS file, 8 shards, batch 1000, reverse index all, 1 writer, same
4-vCPU machine. "Before" is main at b923c2a (Phase 0 profile); "after" is
this branch merged with PRs 11 to 13. `ifcbench open` is new: it opens a
converted database, reports open time, RSS, glibc's live heap, the block
cache, and cold and warm fetches of 20,000 random ids. Heap profiles and
the holder breakdown are in `/mnt/project-files/evictable-blocks-2026-12/`.

| | before | after |
| --- | --- | --- |
| full write (convert) | 45.6 s, peak RSS 8.26 GiB | 26.8 s, peak RSS 4.28 GiB |
| full write, `--block-cache 0` | | 28.2 s, peak RSS 4.03 GiB |
| reopen | 13.9 s, RSS 5.01 GiB | 11.5 s, RSS 3.44 GiB |
| live heap after reopen | 4.58 GiB (massif) | 3.26 GiB |
| live heap after reopen, `--block-cache 64m` | | 2.67 GiB |
| live heap after reopen, `--block-cache 0` | | 2.57 GiB |
| fetch p50, all resident | 217 µs | 4.7 µs |
| fetch p50, `--block-cache 64m` (86% misses) | | 169 µs |

Where the write-path memory went, by heap profile (before): the shard
view's tag index 26% (a one-id imbl set costs about 1.2 KB), claim bodies
17%, incidence 17%, the since-tombstone and revision-total maps 7%. Claim
bodies were pinned three times: by sealed blocks, by the shard view's
latest map and by the feed index. All three now let go, the tag index
holds small sets inline, and the counter maps are derived.

Notes:

- Write got faster mostly because a seal no longer re-derives every shard
  map from every claim; it moves the sealed revisions to the new block.
- A budget frees about 0.7 GiB of live heap here (the decoded bodies), but
  RSS barely moves: glibc keeps the freed pages, because the bodies were
  decoded at open between allocations that stay. An allocator that
  returns memory, or open not decoding bodies at all (index runs on disk),
  is what turns live heap into RSS.
- A miss decodes one page of about 16 KiB (about 90 claims). Decoding is
  about 2 µs per claim, so a miss costs 150 to 200 µs; with 64 KiB pages
  it was 650 µs. Faster claim decode is the next lever for small budgets.
>>>>>>> origin/main

## Streaming the input (2026-12-20)

`bench --cuts all --no-reads`, 4 vCPU, main after PR 17. Before writing,
the bench holds the parsed file (0.31 GiB) and the full converted claim
list (0.68 GiB more). `--stream` converts each batch in its writer just
before writing it, so the list never exists whole while the database
fills.

| mode | ingest | peak RSS | DB growth |
| --- | --- | --- | --- |
| whole list (default) | 26.2 s | 4.28 GiB | 3.29 GiB |
| `--stream` | 26.2 s | 3.81 GiB | 3.50 GiB |

The database itself then holds most of the peak, and it grows with every
claim: indexes and revision rows, not blocks. A 64 MiB block cache only
takes the default run's peak to 4.09 GiB. Memory that stays flat as the
file grows needs the indexes on disk (phase 6 of the splittable-shards
plan).

## `Database::ingest` (2026-12-20, D-050-55)

`--ingest` loads through `Database::ingest`: one producer converts batch by
batch, any free lane takes the next batch, and batch sizes come from the
smoothed commit cost per claim and `--ingest-target MS`. Full HITOS, 4 lanes,
4 vCPU, `--no-reads`:

| Mode | ingest | peak RSS | commits | in flight |
| --- | --- | --- | --- | --- |
| `--stream`, 4 sessions, batch 1,000 | 20.7 s | 3.79 GiB | 1,101 | n/a |
| `--ingest --ingest-target 50` | 23-28 s | 3.71 GiB | 1,845 | 9 MiB |
| `--ingest` (250 ms, default) | 20.3 s | 3.98 GiB | 274 | 47 MiB |
| `--ingest --ingest-target 1000` | 14.3 s | 4.69 GiB | 76 | 72 MiB |

With one lane, `--ingest` beats one `--stream` session (25.4 s vs 29.3 s),
because the producer converts while the lane commits. The first version
pinned each id to a lane and the slowest lane held up the rest (27 s at 4
lanes); letting any free lane take the next batch fixed that. Reopen
verified every claim in each run. Run-to-run noise here is about 10%.

## Declared indexes (2026-12-20, D-050-56)

`--declare` commits one `index_recipe` claim before loading: a tag index for
storey only, and reverse rows for rooted IFC types (those with a GlobalId)
only. Full HITOS, 4 sessions, `--stream`, 4 vCPU:

| | ingest | peak RSS | reopen |
| --- | --- | --- | --- |
| Nothing declared (everything indexed) | 21.7 s | 3.77 GiB | 11.0 s |
| `--declare` | 12.9 s | 2.21 GiB | 8.3 s |

Reads stay correct, but an undeclared index costs a scan. `find_by_tag` on
the STEP number (not declared) took 800 ms p50 by scan, against microseconds
with the index; storey (declared) was unchanged at 0.85-0.98 ms. `incident`
finds no rows for resource kinds, which the recipe leaves out. So declare
what the application reads. Disk was 323 MiB against 204 MiB in this run;
that is not explained yet and is worth a look before relying on it.

## Background plan changes (2026-12-20, D-050-57)

`--declare-after` loads the whole file with nothing declared, then commits
the recipe and keeps committing one-claim probes until the plan is built.
The recipe now also declares both IFC scopes (`IFCB_NO_SCOPES=1` leaves them
out). Full HITOS, 4 sessions, `--stream`, 4 vCPU:

| | result |
| --- | --- |
| Recipe commit returns | 31 ms |
| Plan built | 3.5 s |
| One-claim commits during the build | 13,354, p50 135 µs, max 0.30 s |

Before the build moved off the shard and index queues, the same run got 67
commits through at 330 µs p50 with a 1.8 s worst case.

Loading with `--declare` from the start:

| Recipe | ingest | peak RSS |
| --- | --- | --- |
| storey + rooted types + both scopes | 13.4 s | 2.20 GiB |
| storey + rooted types, no scope sets | 12.2 s | 1.92 GiB |

So the scope sets cost about 0.28 GiB here. The 323 MiB disk figure in the
previous section did not reproduce: disk was 206-214 MiB across these runs.

## Incidence runs (2026-12-20, D-050-58)

`--index-memory SIZE` caps the incidence rows held in memory; older rows go
to sorted run files. Full HITOS, nothing declared (every kind reverse
indexed, 2.2M rows), 4 sessions, `--stream`, 4 vCPU:

| `--index-memory` | ingest | peak RSS | runs at the end | `incident` Head p50 |
| --- | --- | --- | --- | --- |
| unset (all in memory) | 22.5 s | 3.78 GiB | 0 | 5.2 µs |
| 64m | 20.4 s | 2.93 GiB | 8 files, 2.15M rows | 10.9 µs |
| 16m | 20.3 s | 2.84 GiB | 14 files, 2.21M rows | - |

The `disk` column now includes the runs, about 140 MiB (67 bytes a row).
Spilling frees about 430 bytes per row. The p99 (22 ms, on hubs with
thousands of rows) is the same either way. What remains in memory is
mostly the claim revision lists, the tag and scope indexes, and the feed.

## Tag and scope runs (2026-12-20, D-050-59)

`--index-memory` now covers the tag index and scope sets too: half for
incidence rows, half for tag and scope entries. Full HITOS, nothing declared
(every tag, scope and kind indexed), 4 sessions, `--stream`, 4 vCPU:

| `--index-memory` | ingest | commit p50 | peak RSS | runs at the end |
| --- | --- | --- | --- | --- |
| unset (all in memory) | 20.1 s | 49.9 ms | 3.80 GiB | none |
| 128m | 18.1 s | 38.1 ms | 2.27 GiB | incidence 8 files, 2.15M rows; tags and scopes 16 files, 2.95M entries |

Reads, 2,000 samples each:

| | unset | 128m |
| --- | --- | --- |
| `fetch_latest` p50 | 4.4 µs | 5.0 µs |
| `incident` Head p50 | 4.8 µs | 7.7 µs |
| `find_by_tag` #n p50 | 4.9 µs | 18.4 µs |
| `live_ids` of a whole scope (with a kind filter) | 0.37 s | 0.74 s |

The runs take about 330 MiB on disk while the database is open. They are
deleted at close and rebuilt at open.
