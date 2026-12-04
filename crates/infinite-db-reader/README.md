# infinite-db-reader

Readers over an [InfiniteDB](https://crates.io/crates/infinite-db) claim ledger.

A claim is one asserted fact: an id, a revision, a kind, and zero or more endpoints. The ledger keeps every revision. This crate does not write claims. It reads them as a graph, a hypergraph, a place forest, a bigraph, or a higraph, depending on the profile you pass.

A profile is data. It says which kinds are edges, which kind is containment, which roles are tails or heads, and which tags carry weights, names, and regions. The same claims plus a different profile are a different structure.

## Live and sealed

A live answer may grow as claims arrive. A sealed answer is fixed at a cut. Constructors that can claim absence, a partition, or a shortest path take a [`Sealed`](crate::Sealed) view and return another `Sealed` value at the same cut. A live view does not type-check as that input. Two sealed inputs that disagree about the cut are reported, not averaged.

Conflicts are reports. Two parents for one node leave both claims in the ledger and return an unresolved parent. The reader does not pick a winner.

## Example

```rust
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Kind, Role};
use infinite_db::SealedCut;
use infinite_db_reader::family::graph::simple_graph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::source::admit;

let claims = vec![Claim::new(
    NodeId::from_raw(10),
    RevisionId::legacy(1),
    SpaceId(1),
    Kind::new("link"),
)
.with_endpoints(vec![
    Endpoint::new(Role::new("n"), NodeId::from_raw(1)),
    Endpoint::new(Role::new("n"), NodeId::from_raw(2)),
])];
let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
let admitted = admit(&claims, &cut);
let graph = simple_graph(&admitted, &Profile::graph());
let hyper = hyper::read(&claims, &Profile::hypergraph());
assert_eq!(graph.value().graph().edges().len(), 1);
assert_eq!(hyper.graph().edges().len(), 1);
```

`examples/mix_and_match.rs` runs the same claims through a graph, a hypergraph, a bigraph, and a higraph.

## Features

Graph and hypergraph views are always compiled. The rest are optional.

| feature | adds |
|---|---|
| `place` | place forest |
| `bigraph` | place plus links |
| `higraph` | enclosure, regions, attachment |
| `chart` | positions from vector keys |
| `analytics` | center, periphery, constellations |
| `incremental` | feed-driven views and a crash-safe cursor |
| `profiles-as-claims` | store a profile as a claim |
| `fixtures` | unstable claim fixtures for tests and examples |

Decisions are in [`docs/READERS_SEMANTICS.md`](docs/READERS_SEMANTICS.md), including D-R7 (a sealed answer inherits its cut) and D-R16 (the reader is domain-free).

## Requirements

MSRV is 1.85. The license is MIT.
