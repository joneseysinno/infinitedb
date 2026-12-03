# InfiniteDB 0.4.1 parallel baseline (P2)

Numbers for INV-PARALLEL-SCALING. Later 0.5 comparisons must use this machine.
The criterion harness is on branch `0.4.x` at tag `v0.4.1`
(`legacy/infinite-db-0.4/benches/parallel.rs` in that tree). D-050-17 records
that this file never received a measured sample.

## Machine

| | |
|---|---|
| CPU | AMD Ryzen Threadripper 2950X 16-Core, 32 logical processors, 3.5 GHz |
| RAM | 32 GB |
| OS | Windows 11 Pro, 10.0.26300, 64-bit |
| rustc | 1.94.1 (e408947bf 2026-03-25) |
| cargo | 1.94.1 (29ea6fb6a 2026-03-24) |
| commit | `d193986` (tag `v0.4.1`). The harness is on branch `0.4.x`, not on this branch. |
| `available_parallelism` | 32 |

## What each scenario measures

Each write scenario opens a fresh database outside the timed section, then times
the writes and their session commits. One commit per session, 48 records per
session. Criterion sample size 10, 1s warmup, 4s measurement.

| id | scenario |
|---|---|
| (a) | N sessions, each in its own space, points spread across the 8-bit grid |
| (b) | N sessions into one space, points clustered in a 4×4 corner |
| (c) | frame-query latency while (a) runs at N = 32; 64 seeded hyperedges |
| (d) | directed hyperedges whose endpoints sit at opposite corners of a 16-bit space |
| (e) | synthetic IFC-shaped batch: 64 members, 48 connections, 48 `place` claims, via the bulk import session |

## Results

No 0.4.1 sample was recorded. The ratio gate is explained in D-050-17 in
`crates/infinite-db/SEMANTICS.md`: there is no denominator, so 0.5.0 does not
claim a pass. 0.5 scenarios (f) and (g) are `crates/infinite-db/tests/scaling.rs`.

```
(pending)
```
