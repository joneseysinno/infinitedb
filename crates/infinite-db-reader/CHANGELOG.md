# Changelog

## 0.4.0

Requires `infinite-db` 0.8.0.

- Fixed: a lens could show another value than the same lens on another ledger
  with the same claims, when two changes had the same time (D-R20).
- Added: `admit_in`, `source::latest_in`, `Projection::from_claims_in` and
  `IncrementalGraph::from_claims_in` take the ledger's order. Use them for
  claims you read yourself from a ledger that imports.
- Saved graphs and projections have a new mark. Files from before are read,
  except on a ledger with imports, where the lens is built again once. Earlier
  readers do not read the new files.

## 0.3.0

Requires `infinite-db` 0.7.0, which is breaking, so the reader moves to
0.3.0. Stored profiles are unchanged.

- Changed: `Sealed::cut`, `Sealed::into_parts` and `Admitted::cut` give a
  `Basis`, which is a cut of main or a branch at one state. It compares with
  a `SealedCut`; `Basis::main` has the cut itself.
- `EndScopeSource::load_branch` and `CutSource::load_branch`: every family
  reads a branch. Combining a branch's answer with main's is a
  `CutMismatch`, and `SealCache` keeps them apart (SES feedback R-14).

- Faster on large or lopsided data, with the same answers (D-R19). Edges with
  very many ends: `bfs`, `dfs`, `dijkstra`, `reachable`, `strong_components`,
  `topological`, `constellations`. Deep trees: `project`, `home_of`,
  `lowest_common`, `ports`, `boundary_summary`. Also `center_periphery`,
  `modularity`, `laminar_zoom`, `compose`, `staleness_closure` and
  `EndScopeSource` over links on links.
- `Adjacency::by_ends`, with a default, so a view of your own needs no change.
- `standing`: rules such as "every calculation on the project is issued",
  kept current from the feed. `StandingRules::advance` moves from cut to cut
  and returns the roots that turned; `verdict` gives the count and the proof.
  One change costs the links it touches (D-R17, SES feedback R-13).
- `package`: a subgraph closed over the relationships a profile names, with
  every end that points outside listed for the importer to bind (D-R18, SES
  feedback R-12).
- `ReaderError::Missing` and `ReaderError::Unbound`.

## 0.2.0

Requires `infinite-db` 0.6.0, which is breaking, so the reader moves to
0.2.0. 0.1.2 was never published; its entry below ships in 0.2.0. Stored
profiles are encoding version 3; versions 1 and 2 still decode.


- `FeedSource::presence` and `FeedSource::buried` tell buried ids from
  silent ones (infinite-db D-050-39).
- New `absence` module: `Template`, `Slot`, `expect` and `empty_slots`
  compute template-driven empty slots; `contested` lists subjects a
  `Conflict` judgment pins (infinite-db D-050-41, D-050-43);
  `void_ratio` gives the silent share of a declared space (D-050-44).
- Graph walks are iterative: `dfs`, strongly connected components, union
  find, place depths, and cycle finding no longer overflow the stack on
  deep chains (audit M1). A 200k-deep place chain builds and answers depths.
- `EndScopeSource` admits a link whose endpoint is another admitted link,
  whatever the two ids' order (audit M10).

- `FeedSource::bootstrap`, and any `apply_chunk` that changes more than 1/16
  of the visible claims, rebuild `claims` from the join in one pass. A
  bootstrap was O(n²): 80k claims took 16 s and now take 0.14 s (audit H6).

## 0.1.2

Reader answers for feedback R-11. Additive for callers on 0.1.1, except stored profiles are now written as encoding version 3. Versions 1 and 2 still decode.

- `Profile.role_polarity_by_kind` names a polarity for one `(kind, role)`. Lookup checks that map before `role_polarity`.
- `orient_by_role` lets either map override a stored endpoint polarity.

## 0.1.1

Reader answers for feedback R-1 through R-10. Additive for callers on 0.1.0, except stored profiles are now written as encoding version 2. Version 1 profiles still decode. Requires `infinite-db` 0.5.1 for `live_ids`, `fetch_latest`, and `revision_count`.

- `FeedSource::apply_chunk` updates only the ids in the chunk and returns those ids.
- `Projection<K>` keeps a derived key index from the feed, with a crash-safe cursor (`incremental`).
- Tag ids below `0x0100_0000` are the application band. A kit range may not straddle that bound.
- `Profile.orient_by_role` lets `role_polarity` override a stored endpoint polarity.
- A profile may name several containment kinds, and membership kinds may carry a region when the claim has none.
- `EndScopeSource` loads nodes in given scopes and the relationships whose ends stay inside those nodes.
- `Admitted::from_cut_claims` wraps claims already read at a cut.
- `staleness_closure` and `typed_endpoint` are domain-free checks over kinds, roles, and caller extractors.

## 0.1.0

First release of the claim-ledger reader.

- Profiles turn one ledger into a graph, a hypergraph, a place forest, a bigraph, or a higraph.
- Combinators filter, union, intersect, zoom, contract, expand, and compose.
- Algorithms cover reachability, distances, components, center and periphery, constellations, and chart flow vectors.
- Incremental views follow the claim feed. A cursor and its lattice are one file.
- Tag ids are content-addressed per namespace. Reload unions every writer's names.
- Sealed answers inherit the cut of their input.

Known limits: there is no textual profile language, and reader indexes are not persisted. At one million nodes a release build made 500,000 hypergraph edges in 4.10s and applied that same feed incrementally in 3.97s. The scale bench records numbers; it is not a pass/fail gate.
