# InfiniteDB 0.4.1 parallel baseline (P2)

Numbers for INV-PARALLEL-SCALING. Later 0.5 comparisons must use this machine.
The criterion harness is `legacy/infinite-db-0.4/benches/parallel.rs`.

## Machine

| | |
|---|---|
| CPU | AMD Ryzen Threadripper 2950X 16-Core, 32 logical processors, 3.5 GHz |
| RAM | 32 GB |
| OS | Windows 11 Pro, 10.0.26300, 64-bit |
| rustc | 1.94.1 (e408947bf 2026-03-25) |
| cargo | 1.94.1 (29ea6fb6a 2026-03-24) |
| commit | `d193986` (tag `v0.4.1`), measured from `legacy/infinite-db-0.4` on `v0.5-dev` |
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

Filled by the P2 run. Until that run is pasted below, the absolute thresholds in
`crates/infinite-db/SEMANTICS.md` have no measured denominator and X2 cannot pass.

```
(pending)
```
