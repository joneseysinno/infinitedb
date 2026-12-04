# Changelog

## 0.1.0

First release of the claim-ledger reader.

- Profiles turn one ledger into a graph, a hypergraph, a place forest, a bigraph, or a higraph.
- Combinators filter, union, intersect, zoom, contract, expand, and compose.
- Algorithms cover reachability, distances, components, center and periphery, constellations, and chart flow vectors.
- Incremental views follow the claim feed. A cursor and its lattice are one file.
- Tag ids are content-addressed per namespace. Reload unions every writer's names.
- Sealed answers inherit the cut of their input.

Known limits: there is no textual profile language, and reader indexes are not persisted. At one million nodes a release build made 500,000 hypergraph edges in 4.10s and applied that same feed incrementally in 3.97s. The scale bench records numbers; it is not a pass/fail gate.
