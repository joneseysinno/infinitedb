# Reader semantics

Decisions for `infinite-db-reader`. The plan these decisions came from,
`READERS_PLAN.md`, is not in this repository; the decisions here and
[`READERS_LEDGER.md`](READERS_LEDGER.md) are what the crate follows. Storage
behaviour is the core's `SEMANTICS.md`. This crate does not change storage.

## Vocabulary

| term | meaning |
|---|---|
| source | where claims come from for one read: a cut, a frame at a cut, or a feed tail |
| selector | a predicate over claims and endpoints |
| profile | named selectors and role maps that say how claims become structure |
| view | a structure built from a source through a profile |
| capability | a trait a view offers |
| combinator | a function from views to a view |
| contains | place-forest parent. One container. Never the enclosure relation |
| encloses | higraph reachability over place and member edges. Never the place parent |
| home | lowest common container of an edge's endpoints |
| site / name | a place hole, and an open link name, used by composition |
| live / sealed | an answer that may grow, or an answer fixed at a cut |

## D-R1 — One crate, feature-gated families

`infinite-db-reader` is one crate. Graph and hypergraph views are always
compiled. Features: `place`, `bigraph` (implies `place`), `higraph` (implies
`bigraph`), `chart`, `analytics`, `incremental`, `profiles-as-claims`, and
`fixtures` (unstable, off by default, for tests and examples). A family becomes
its own crate only if its dependencies diverge (G-R-SPLIT).

## D-R2 — Independent versioning

The crate starts at `0.1.0`. Version `0.2.0` depends on `infinite-db` 0.6.0
and `infinite-db-vkey` 0.6.0; `0.3.0` depends on 0.7.0 and 0.6.1. 0.1 publishes when G-R-PUBLISH is green.

## D-R3 — The reader never writes, except profile claims

A view is a pure function of a source, a profile, and a cut. Storing a profile
is an ordinary `assert_claim` by the application. The reader has no write API.
Reader indexes, when they exist, live in the reader's own directory.

## D-R4 — Capabilities over a type hierarchy

Algorithms are generic over the traits in `cap`. A bigraph is not a subtype of
a hypergraph. Forgetting place, or expanding a hyperedge, is a combinator
because that map is not unique.

## D-R5 — Profiles are data and may be claims

`Profile` has a stable byte encoding owned by this crate. With
`profiles-as-claims`, the encoding is the payload of a `reader_profile` claim.
A view built from a stored profile records that claim's `(id, revision)`.
Encoding version 2 adds `orient_by_role`, extra containment kinds, and
membership regions. Version 1 bytes still decode, with those fields off.
Encoding version 3 adds `role_polarity_by_kind`. A polarity lookup checks
`(kind, role)` first, then `role`. Versions 1 and 2 still decode, with an
empty by-kind map.

## D-R6 — Tag registry with namespaces

`TagRegistry` maps `(namespace, name)` to `TagId`. Each namespace owns a half-open
id range. The reader namespace is `reader`, ids `0x0100_0000..0x0101_0000`, with
`attach`, `region`, `site`, `name`, `weight`, and `profile` pre-registered at
fixed offsets. Every other id is `start + H(namespace, name) mod (end - start)`,
so two registries that share a range agree without a counter. A hash collision
is a registry error, the same way any other conflict is reported (D-R8).
Overlapping ranges are a registry error, including when a reload sees two
namespaces. Reload keeps the latest revision of each `tag_registry` claim
(INV-R-TAG-NAMESPACE). Ids below `0x0100_0000` are application-owned. A
namespace range may sit entirely in that band or entirely at or above it.
A range that straddles the bound is a registry error.

## D-R7 — Monotonicity is a type

`Live<T>` may grow and never claims absence. `Sealed<T>` is built only from a
`SealedCut`, and `Sealed::new` is crate-private. A sealed family constructor
takes `Admitted`, claims that `CutSource::load`, `FrameSource::load`, or
`admit` have filtered with `SealedCut::admits`. `MonoClass` is `Monotone` or
`NeedsSeal`; the pipeline class is the join. A `Not` selector is `NeedsSeal`
because it claims absence.

A sealed answer carries its `Basis`: a cut of main, or a branch and how much
it held. `load_branch` reads a branch. Combinators and `SealCache` compare
the whole basis, because a branch and main at its fork share a cut and
differ in what they say (SES feedback R-14).

## D-R8 — Conflicts are reports

Two parents, an enclosure cycle, a region member assigned twice, a composition
name clash, and a missing port binding are sealed reports. The reader does not
pick a winner. Both writes stay in the ledger.

## D-R9 — Bounded fork-join pool

`DescentPool` uses `std::thread` and a bounded channel. Width defaults to
`available_parallelism`. Results match the sequential function
(INV-R-FORKJOIN-EQUIV). Rayon is not a dependency.

## D-R10 — Determinism

Outputs are ordered by `NodeId`, then role, then polarity, unless the algorithm
defines an order. Ties break by id. The same claims produce the same bytes
across runs.

## D-R11 — Hypergraph to graph is explicit

`clique_expand`, `star_expand`, and `directed_expand` are combinators. Star
expansion is the default because it is lossless: the hyperedge becomes a node.
`star_contract` inverts it (INV-R-EXPAND-ROUNDTRIP).

## D-R12 — Bigraph composition is a reader operation

`compose` plugs inner roots into outer sites and joins open names of equal
value. It does not write. Clashes, arity mismatches, and unbound sites are a
sealed report. Composition is associative where it is defined
(INV-R-COMPOSE-ASSOC).

## D-R13 — Distributive expansion is streamed

`expand_distributive` returns a page and a continuation. It does not
materialise the full expansion unless the caller keeps asking. Pages are
ordered by member id, so a parallel page matches a sequential page.

## D-R14 — Flow vectors are re-grounded on positions

Direction is the per-lane difference of the tail and head vector keys in the
lowest common chart-bearing container. `quantize_direction` matches the core
`reader_sdk` buckets bit for bit. An edge with no positions, or with no common
chart, has no vector. The core example `flow_vector_reader` still subtracts
node ids. That subtraction is noise under D-ID1. It is a shape demo. This crate
does not change the core (INV-R-CORE-UNTOUCHED); the grounded implementation is
`algo::flow`.

## D-R15 — Simplicial faces are an algorithm

`faces(k)` treats an n-ary edge as an (n−1)-simplex and returns its
(k−1)-faces, which are the k-subsets of its endpoints. A 3-ary edge has three
pairs and three singletons.

## Invariants

- **INV-R-CORE-UNTOUCHED** — this crate does not modify `infinite-db` or `infinite-db-vkey`.
- **INV-R-PURE** — a view at one source, profile, and cut does not depend on build order or parallelism.
- **INV-R-REBUILD** — applying a feed in chunks equals a cold build at the same claims.
- **INV-R-MONO** — a `Live` answer never loses an element when admitted claims are added.
- **INV-R-SEALED-REPEAT** — a sealed answer at a cut is unchanged by later writes, compaction, index rebuild, reopen, and a copy into a database with a different shard count.
- **INV-R-PROFILE-EQUIV** — a built-in profile and the same profile stored as a claim build the same view.
- **INV-R-FORGET** — dropping membership from a higraph yields the bigraph profile; dropping place from a bigraph yields the hypergraph profile.
- **INV-R-EXPAND-ROUNDTRIP** — star expansion then star contraction restores the hyperedges.
- **INV-R-ZOOM-PROJECTION** — zoom at depth d matches contracting every subtree below d. An edge whose endpoints lift to fewer than two nodes is dropped, the same rule as contraction.
- **INV-R-ENCLOSURE-STORAGE** — membership edges do not change place parents, homes, or positions.
- **INV-R-COMPOSE-ASSOC** — composition is associative where the bindings are defined.
- **INV-R-FORKJOIN-EQUIV** — `DescentPool` matches the sequential map.
- **INV-R-ORDER** — outputs do not depend on insertion order.
- **INV-R-TAG-NAMESPACE** — tag ids are unique across namespaces.

## Monotonicity ledger

| function | class |
|---|---|
| nodes, edges, incident, neighbours | live |
| reachable-from | live |
| shortest path exists | live |
| shortest path length | sealed |
| connected components as a partition | sealed |
| parent, ancestors | sealed |
| forest check, cycle report, topological order | sealed |
| home, lowest common container | sealed |
| encloses, blob intersection, blob union | live |
| complement, difference, exact set equality | sealed |
| distributive expansion | live, streamed |
| region multiply-assigned report | sealed |
| port contract report | sealed |
| zoom | sealed |
| contraction | sealed |
| clique and star expansion | live |
| composition | sealed |
| center, periphery, modularity, constellations | sealed |
| flow vectors | sealed |
| k-faces | live |

## D-R16 — The reader is domain-free

The reader is domain-free. Application read shapes live in the application.
This crate carries no application vocabulary, kind list, or shape catalogue.
An application shapes its reads against the published API.
G-R-SES is retired by this decision.

Derived indexes, staleness, and typed-link checks take kinds, roles, tags,
and closures from the caller. They do not parse an application payload.

## D-R17 — A standing rule is counted, not read again

A rule names its roots with a selector and what must hold at one with
conditions joined by steps (`every`, `some`, `not`, a pin that is current).
Each quantifier keeps, for every node, how many members it has and at how
many the condition holds. A changed claim updates the links it makes and the
links that end at it. A node passes the change on to the quantifiers outside
only when its counts moved. So the cost follows the change.

`every` and `not` claim absence, so rules move from one cut to a later one
(D-R7). The feed is ordered by session and can run past the cut; what the cut
does not admit is left for the next advance.

`every` over no members does not hold: nothing proves it. A caller that wants
the other reading asks for it with `not some`.

A condition cannot refer to itself, so staleness that spreads from input to
input stays with `staleness_closure`.

## D-R18 — A package names what it follows

`package` includes a relationship only if the profile names it. An edge the
profile leaves out is not in the package and is not listed either, so a
profile that forgets one loses data rather than leaking it. Every end of a
packaged claim that points outside is listed as open. A pin on a packaged
node brings the revision it names.

Binding writes a claim beside the package, outside id to own id. The packaged
claims are not rewritten, because a changed endpoint would break their
signatures (infinite-db D-050-62). Payloads are not read (D-R16).

## Gates

- **G-R-SES** — retired. Superseded by D-R16. The reader does not ship application shapes.
- **G-R-CORE** — no core change was required. Incidence is read per node. A batched incident API, and `SealedCut: Hash + Ord`, can land later as their own core change. The reader works without them.
- **G-R-PERF** — `benches/scale.rs` records timings. Persisted reader indexes wait on those numbers.
- **G-R-DSL** — deferred past 0.1.0. There is no textual profile or combinator language in this release.
- **G-R-PUBLISH** — publish 0.1.0 when the mix, conflict, and code-shape goldens are green, all nine review probes are green, the CI gate is green, the incremental bench has been recorded at 10^6 claims, and the 0.1 API freeze is complete. Applications depend on `infinite-db-reader = "0.1"`. A break that an application forces goes to 0.2.
- **G-R-SPLIT** — no family has a divergent dependency.

## Ledger retirements

Rows in `docs/READERS_LEDGER.md` that are not graph readers are retired in
`tests/ledger.rs`. Density, mirror, registry, nexus, ephemeris, and graze rows
belong to layers this crate does not own (D-050-7, D-SC5).
`transfer_resumes_from_injected_copying_phase` is vacuous under D-B12 because
composition does not write.

## D-R19 — An edge is a stop, not a clique

One edge over n nodes makes each of them a neighbour of every other. Walks that
list neighbours node by node read that edge n times, n ends each.

1. `Adjacency::by_ends` says that an edge leads from every end that may enter
   it to every end it may be left through. Then an algorithm reads the edge once.
   The default is `None`, which is always right: the algorithm asks
   `out_edges`. A view that overrides `out_edges` in its own way leaves it so.
2. The answers are those of `out_edges`. Tests run every algorithm both ways.
3. `center_periphery` is exact. It skips the nodes that bounds from earlier
   walks rule out, and walks once for nodes on the same edges. On a ring no node
   is ruled out, so it walks from each.
4. A place knows an ancestor further up, so depth, lowest common container and
   home take a logarithmic number of steps in the depth of the tree.

## D-R20 — The ledger says which claim is newer

A lens keeps one claim per id. Which one is the ledger's to say (D-050-93): when
two have the same time, the claims alone do not tell who wrote them.

1. Lenses made from a database compare by its `claim_order`, and so agree with
   its own reads and with the same lens on every ledger that has the claims.
2. Constructors that take only claims compare as in a ledger without imports.
   The ones ending in `_in` take the order.
3. A cursor still compares revisions within one session, where that is right.
4. A saved lens has dropped the claims that lost. One saved before this rule is
   built again when its ledger has imports.
