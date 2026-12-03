# InfiniteDB

A durable, parallel ledger of claims and their physical residence. Structures
built from claims are lenses and are not stored.

The library is [`crates/infinite-db`](crates/infinite-db). Vector keys are
[`crates/infinite-db-vkey`](crates/infinite-db-vkey). Decisions are in
`crates/infinite-db/SEMANTICS.md`. The stored shape is `STORAGE_CONTRACT.md`
in the parent directory of this workspace.

## Four tiers

Claims, the truth layer, and residence belong to storage. Lenses (graphs,
forests, curves, analytics) belong to readers. Residence, including block
order, does not change an answer.

## What is not storage

Path analysis, the place forest, zoom, hypergraph and bigraph interpretations,
composition, and geometric statistics are readers. They take the claim feed.
Replication is 0.5.1. This release does not migrate 0.4 databases.

`cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings`
are the workspace gate, together with `scripts/check.sh`.

Live index reads are eventually consistent with `commit`. `fetch` is not.
Seal for read-your-writes.
