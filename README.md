# InfiniteDB

[![infinite-db-reader](https://img.shields.io/crates/v/infinite-db-reader.svg)](https://crates.io/crates/infinite-db-reader)

A durable, parallel ledger of claims and their physical residence. Structures
built from claims are lenses and are not stored.

The library is [`crates/infinite-db`](crates/infinite-db). Vector keys are
[`crates/infinite-db-vkey`](crates/infinite-db-vkey). The claim reader is
[`crates/infinite-db-reader`](crates/infinite-db-reader)
([crates.io](https://crates.io/crates/infinite-db-reader)).
[`crates/infinite-db-server`](crates/infinite-db-server) keeps shared copies of
databases online, and [`crates/infinite-db-sync`](crates/infinite-db-sync) syncs a
program's own databases with it. [`deploy`](deploy) puts that server on a machine.
[`crates/infinite-db-ifcbench`](crates/infinite-db-ifcbench) is a command-line
benchmark that loads an IFC building model as claims (not published). Decisions are in
`crates/infinite-db/SEMANTICS.md`. The decisions cite a storage contract,
`STORAGE_CONTRACT.md`, that is not in this repository; until it is,
`SEMANTICS.md` is the reference for the stored shape.

## Four tiers

Claims, the truth layer, and residence belong to storage. Lenses (graphs,
forests, curves, analytics) belong to readers. Residence, including block
order, does not change an answer.

## What is not storage

Path analysis, the place forest, zoom, hypergraph and bigraph interpretations,
composition, and geometric statistics are readers. They take the claim feed.
Replication is 0.5.3. This release does not migrate 0.4 databases.

`scripts/check.sh` is the workspace gate. CI runs `scripts/check.sh --ci`
(every correctness gate) and `scripts/check-reader.sh`; the performance
gates (`reader_clone_gate`, `memory_gate`, `scale_gate`) run only in the full
local `scripts/check.sh`. Plain `cargo test --workspace` compiles out most
reader tests; use `--all-features`.

When `commit` returns, `fetch` and live index reads see that intent. Seal
is the repeatable-cut and as-of tool. On the embedded profile a commit
fsyncs the session WAL once; `incident` can filter by kind. A commit that
returns `Ok` survives power loss. A commit that returns `Err` is not
admitted later, unless the error is `EngineError::CommittedWithError`
(`err.is_committed()`): that intent is durable, reopen admits it, and it
must not be retried.
