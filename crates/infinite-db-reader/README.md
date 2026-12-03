# infinite-db-reader

Mix-and-match readings of an InfiniteDB claim ledger. A profile says which claims are edges, which kind is containment, and which tags mark ports, regions, and weights. The same claims can be a graph, a hypergraph, a place forest, a bigraph, or a higraph.

Decisions and invariants live in `docs/READERS_SEMANTICS.md`. The core crates are not modified.

## Cookbook

Start from one claim set (`fixture::mix_claims` is the shared example):

```rust
use infinite_db::ids::RevisionId;
use infinite_db::SealedCut;
use infinite_db_reader::family::graph::simple_graph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::fixture::mix_claims;
use infinite_db_reader::profile::Profile;

let claims = mix_claims();
let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
let graph = simple_graph(&claims, &Profile::graph(), &cut);
let hyper = hyper::read(&claims, &Profile::hypergraph());
let bigraph = Bigraph::read(&claims, &Profile::bigraph(), &cut);
let higraph = Higraph::read(&claims, &Profile::higraph(), &cut);
let _ = (graph, hyper, bigraph, higraph);
```

What changes between those lines is the profile, not the claims.

- `Profile::graph` keeps undirected binary edges and merges parallels. That answer is sealed.
- `Profile::hypergraph` keeps every undirected link, including ternary edges and edges whose endpoint is another edge. Adjacency defaults to star expansion, which is lossless: `star_expand` then `star_contract` restores the endpoints.
- `Profile::bigraph` adds the place forest. `project` lifts link endpoints to an ancestor depth. `compose` plugs an inner root into an outer site and returns a view; it does not write.
- `Profile::higraph` adds membership. `intersection` is the nodes enclosed by two blobs. `forget_membership` returns the bigraph, and the place parents are unchanged.

Conflicts are reports. Two place claims for one child leave `parent_of` unresolved and leave both claims in the ledger. A cycle in membership is an enclosure report.

`examples/mix_and_match.rs` runs the cookbook. `examples/ses2027_shapes.rs` runs the five Appendix B shapes. G-R-SES is open: those shapes are the stand-in until an SES2027 list is supplied.

## Features

`graph` and `hyper` are default. `place`, `bigraph`, `higraph`, `chart`, `analytics`, `incremental`, and `profiles-as-claims` opt in. `publish` stays false until G-R-PUBLISH.

```text
cargo test -p infinite-db-reader --all-features
cargo run -p infinite-db-reader --example mix_and_match --features higraph,chart,analytics
cargo bench -p infinite-db-reader --bench scale --features higraph,incremental,place
```

The scale bench records cold build, incremental apply, zoom, and a distributive page. It does not fail on a number. `READER_SCALE` overrides the default of 20_000 claims.
