# infinite-db-reader

Readers over an [InfiniteDB](https://crates.io/crates/infinite-db) claim ledger.

A claim is one asserted fact: an id, a revision, a kind, and zero or more endpoints. The ledger keeps every revision. This crate does not write claims. It reads them as a graph, a hypergraph, a place forest, a bigraph, or a higraph, depending on the profile you pass.

A profile is data. It says which kinds are edges, which kinds are containment, which roles are tails or heads, and which tags carry weights, names, and regions. The same claims plus a different profile are a different structure. `role_polarity_by_kind` names a polarity for one `(kind, role)` and is checked before `role_polarity`. `orient_by_role` lets those maps override a stored polarity.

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
| `incremental` | feed-driven views, `Projection`, and a crash-safe cursor |
| `profiles-as-claims` | store a profile as a claim |
| `fixtures` | unstable claim fixtures for tests and examples |

Tag ids below `0x0100_0000` belong to the application. A kit namespace sits entirely in that band or entirely above it. Built-in profiles only read tags in the reader range.

`EndScopeSource` loads live nodes in given scopes, then the relationships whose every end is one of those nodes. `Projection` files caller-chosen keys from the feed; an `(owner, key)` extractor is enough for a keyed lookup. `staleness_closure` and `typed_endpoint` take kinds and roles as data.

`StandingRules` answers questions such as "is every member of this project approved?" and reports the roots where the answer turned as the ledger moves from cut to cut. `package` gathers a subgraph to send elsewhere and lists every end it leaves open.

Decisions are in [`docs/READERS_SEMANTICS.md`](docs/READERS_SEMANTICS.md), including D-R7 (a sealed answer inherits its cut) and D-R16 (the reader is domain-free).

## Requirements

MSRV is 1.85. This release depends on `infinite-db` 0.7.0 and, with `chart`, `infinite-db-vkey` 0.6.0. The license is MIT.
