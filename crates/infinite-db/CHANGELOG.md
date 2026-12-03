# Changelog

## 0.5.0

A new core against the storage contract. For an application, 0.5.0 stores and
serves claims. It does not include the 0.4 place forest, zoom, higraph
interpretation, or sync. Those stay readers or 0.5.1. crates.io's latest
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
  sync rows are listed in `docs/SYNC_0_5_1_LEDGER.md`. Hilbert order lives only
  in `infinite-db-vkey` as `Order::Hilbert` and affects block order, not answers.
