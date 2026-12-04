//! View combinators (R15).
//!
//! Filter, union, and expansion are live. Difference, zoom, and contraction
//! need a seal because they claim a partition or an absence.

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, Kind, Polarity, Role};

use crate::ReaderError;
#[cfg(feature = "place")]
use crate::cap::Containment;
use crate::cap::{Incidence, Nodes};
use crate::claim_graph::{ClaimGraph, Edge, End};
use crate::mono::{MonoClass, Sealed};
use crate::select::Selector;

#[cfg(feature = "bigraph")]
use crate::family::bigraph::Bigraph;
#[cfg(feature = "higraph")]
use crate::family::higraph::Higraph;
#[cfg(feature = "place")]
use crate::family::place::PlaceForest;

/// Class of `filter`. A `Not` selector needs a seal.
pub fn filter_class(selector: &Selector) -> MonoClass {
    selector.class()
}

/// Union is monotone.
pub fn union_class() -> MonoClass {
    MonoClass::Monotone
}

/// Intersection of two growing sets grows.
pub fn intersect_class() -> MonoClass {
    MonoClass::Monotone
}

/// Difference claims absence.
pub fn difference_class() -> MonoClass {
    MonoClass::NeedsSeal
}

/// Zoom needs a resolved forest.
pub fn project_class() -> MonoClass {
    MonoClass::NeedsSeal
}

/// Contraction needs a partition.
pub fn contract_class() -> MonoClass {
    MonoClass::NeedsSeal
}

/// Clique and star expansion are monotone.
pub fn expand_class() -> MonoClass {
    MonoClass::Monotone
}

/// Composition resolves names.
pub fn compose_class() -> MonoClass {
    MonoClass::NeedsSeal
}

/// Keep edges whose claim matches `selector`. `Not` needs [`filter_at`].
pub fn filter(graph: &ClaimGraph, selector: &Selector) -> Result<ClaimGraph, ReaderError> {
    if selector.class() != MonoClass::Monotone {
        return Err(ReaderError::NeedsSeal);
    }
    Ok(filter_edges(graph, selector))
}

/// [`filter`] at the cut `graph` was sealed with. Works for sealed selectors.
pub fn filter_at(graph: &Sealed<ClaimGraph>, selector: &Selector) -> Sealed<ClaimGraph> {
    graph.map_ref(|graph| filter_edges(graph, selector))
}

/// Edge-id union. The same id keeps the greater weight.
pub fn union(left: &ClaimGraph, right: &ClaimGraph) -> ClaimGraph {
    let mut edges = BTreeMap::new();
    for edge in left.edges() {
        edges.insert(edge.id, edge.clone());
    }
    for edge in right.edges() {
        edges
            .entry(edge.id)
            .and_modify(|current| {
                if edge.weight > current.weight {
                    *current = edge.clone();
                }
            })
            .or_insert_with(|| edge.clone());
    }
    pack(
        left.profile_name(),
        left.nodes().into_iter().chain(right.nodes()),
        edges,
    )
}

/// Edges present in both views.
pub fn intersect(left: &ClaimGraph, right: &ClaimGraph) -> ClaimGraph {
    let mut edges = BTreeMap::new();
    for edge in left.edges() {
        if right.edge(edge.id).is_some() {
            edges.insert(edge.id, edge.clone());
        }
    }
    pack(
        left.profile_name(),
        left.nodes().into_iter().chain(right.nodes()),
        edges,
    )
}

/// Edges in `left` whose ids are absent from `right`.
///
/// Both views must have been sealed at the same cut. The result inherits that cut.
pub fn difference(
    left: &Sealed<ClaimGraph>,
    right: &Sealed<ClaimGraph>,
) -> Result<Sealed<ClaimGraph>, ReaderError> {
    if left.cut() != right.cut() {
        return Err(ReaderError::CutMismatch);
    }
    Ok(left.map_ref(|left| {
        let mut edges = BTreeMap::new();
        for edge in left.edges() {
            if right.value().edge(edge.id).is_none() {
                edges.insert(edge.id, edge.clone());
            }
        }
        pack(left.profile_name(), left.nodes(), edges)
    }))
}

/// Every pair of endpoints becomes an undirected edge.
pub fn clique_expand(graph: &ClaimGraph) -> ClaimGraph {
    let mut edges = BTreeMap::new();
    for edge in graph.edges() {
        let nodes = edge.endpoint_key();
        for i in 0..nodes.len() {
            for j in (i + 1)..nodes.len() {
                let id = derived_id(&[edge.id.raw(), nodes[i].raw(), nodes[j].raw(), 1]);
                let claim = undirected(id, nodes[i], nodes[j], "clique");
                edges.insert(
                    id,
                    Edge {
                        id,
                        claim,
                        ends: vec![neutral(nodes[i]), neutral(nodes[j])],
                        weight: edge.weight,
                    },
                );
            }
        }
    }
    pack(graph.profile_name(), graph.nodes(), edges)
}

/// Star expansion. The hyperedge id becomes a node joined to each endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expanded {
    /// Binary spoke graph.
    pub graph: ClaimGraph,
    /// Original hyperedges, keyed by the hub id.
    pub hubs: BTreeMap<NodeId, Edge>,
}

/// Lossless expansion (D-R11).
pub fn star_expand(graph: &ClaimGraph) -> Expanded {
    let mut edges = BTreeMap::new();
    let mut hubs = BTreeMap::new();
    let mut nodes = graph.nodes().into_iter().collect::<BTreeSet<_>>();
    for edge in graph.edges() {
        nodes.insert(edge.id);
        hubs.insert(edge.id, edge.clone());
        for end in &edge.ends {
            let id = derived_id(&[edge.id.raw(), end.node.raw(), 2]);
            let claim = undirected(id, edge.id, end.node, "star");
            edges.insert(
                id,
                Edge {
                    id,
                    claim,
                    ends: vec![neutral(edge.id), end.clone()],
                    weight: edge.weight,
                },
            );
        }
    }
    Expanded {
        graph: ClaimGraph::from_parts(graph.profile_name(), nodes, edges),
        hubs,
    }
}

/// Inverse of [`star_expand`] (INV-R-EXPAND-ROUNDTRIP).
pub fn star_contract(expanded: &Expanded) -> ClaimGraph {
    let mut edges = BTreeMap::new();
    for (hub, original) in &expanded.hubs {
        let spokes = expanded.graph.incident_edges(*hub).to_vec();
        let mut neighbour_ids = BTreeSet::new();
        for spoke in spokes {
            let ends = expanded.graph.endpoints_of(spoke);
            if ends.first().map(|end| end.node) != Some(*hub) {
                continue;
            }
            for end in ends {
                if end.node != *hub {
                    neighbour_ids.insert(end.node);
                }
            }
        }
        let mut ends = Vec::new();
        for end in &original.ends {
            if end.node == *hub || neighbour_ids.contains(&end.node) {
                ends.push(end.clone());
            }
        }
        let mut edge = original.clone();
        edge.ends = ends;
        edges.insert(*hub, edge);
    }
    let nodes = expanded
        .hubs
        .values()
        .flat_map(|edge| edge.ends.iter().map(|end| end.node))
        .collect();
    ClaimGraph::from_parts(expanded.graph.profile_name(), nodes, edges)
}

/// One directed edge per tail/head pair.
pub fn directed_expand(graph: &ClaimGraph) -> ClaimGraph {
    let mut edges = BTreeMap::new();
    for edge in graph.edges() {
        let tails: Vec<NodeId> = edge
            .ends
            .iter()
            .filter(|end| end.polarity == Polarity::Tail)
            .map(|end| end.node)
            .collect();
        let heads: Vec<NodeId> = edge
            .ends
            .iter()
            .filter(|end| end.polarity == Polarity::Head)
            .map(|end| end.node)
            .collect();
        for tail in &tails {
            for head in &heads {
                let id = derived_id(&[edge.id.raw(), tail.raw(), head.raw(), 3]);
                let claim = directed(id, *tail, *head);
                edges.insert(
                    id,
                    Edge {
                        id,
                        claim,
                        ends: vec![
                            End {
                                node: *tail,
                                role: "tail".into(),
                                polarity: Polarity::Tail,
                                tags: Vec::new(),
                            },
                            End {
                                node: *head,
                                role: "head".into(),
                                polarity: Polarity::Head,
                                tags: Vec::new(),
                            },
                        ],
                        weight: edge.weight,
                    },
                );
            }
        }
    }
    pack(graph.profile_name(), graph.nodes(), edges)
}

/// Replace each block by its lowest id. Crossing edges stay, weights sum.
pub fn contract(sealed: &Sealed<ClaimGraph>, blocks: &[Vec<NodeId>]) -> Sealed<ClaimGraph> {
    sealed.map_ref(|graph| contract_at(graph, blocks))
}

/// Contraction without a cut. Callers that seal a view use [`contract`].
pub(crate) fn contract_at(graph: &ClaimGraph, blocks: &[Vec<NodeId>]) -> ClaimGraph {
    let mut owner: BTreeMap<NodeId, NodeId> = BTreeMap::new();
    for block in blocks {
        let Some(super_id) = block.iter().copied().min() else {
            continue;
        };
        for node in block {
            owner.insert(*node, super_id);
        }
    }
    let map = |node: NodeId| owner.get(&node).copied().unwrap_or(node);
    let mut grouped: BTreeMap<Vec<(NodeId, u8)>, Vec<Edge>> = BTreeMap::new();
    for edge in graph.edges() {
        let mut ends = Vec::new();
        for end in &edge.ends {
            let mut lifted = end.clone();
            lifted.node = map(end.node);
            ends.push(lifted);
        }
        ends.sort_by_key(|end| (end.node, end.role.clone(), polarity_rank(end.polarity)));
        ends.dedup_by_key(|end| (end.node, polarity_rank(end.polarity)));
        let distinct: BTreeSet<NodeId> = ends.iter().map(|end| end.node).collect();
        if distinct.len() < 2 {
            continue;
        }
        let key: Vec<(NodeId, u8)> = ends
            .iter()
            .map(|end| (end.node, polarity_rank(end.polarity)))
            .collect();
        let mut rewritten = edge.clone();
        rewritten.ends = ends;
        grouped.entry(key).or_default().push(rewritten);
    }
    let mut edges = BTreeMap::new();
    for group in grouped.into_values() {
        let mut ordered = group;
        ordered.sort_by_key(|edge| edge.id);
        let weight = ordered.iter().map(|edge| edge.weight).sum();
        let mut edge = ordered.remove(0);
        edge.weight = weight;
        edges.insert(edge.id, edge);
    }
    pack(graph.profile_name(), std::iter::empty(), edges)
}

/// Zoom to `depth`. Deeper nodes become their ancestor at that depth.
///
/// The forest and the links must share a cut. The result inherits it.
#[cfg(feature = "place")]
pub fn project(
    forest: &Sealed<PlaceForest>,
    links: &Sealed<ClaimGraph>,
    depth: usize,
) -> Result<Sealed<Result<ClaimGraph, Vec<NodeId>>>, ReaderError> {
    if forest.cut() != links.cut() {
        return Err(ReaderError::CutMismatch);
    }
    Ok(forest.map_ref(|forest| {
        let links = links.value();
        let mut bad = BTreeSet::new();
        for edge in links.edges() {
            for end in &edge.ends {
                if !matches!(
                    forest.ancestors_of(end.node),
                    crate::mono::Resolved::Known(_)
                ) {
                    bad.insert(end.node);
                }
            }
        }
        if !bad.is_empty() {
            return Err(bad.into_iter().collect());
        }
        let lift = |node: NodeId| -> NodeId {
            match forest.ancestors_of(node) {
                crate::mono::Resolved::Known(chain) => {
                    let here = chain.len();
                    if here <= depth {
                        node
                    } else {
                        chain[here - depth - 1]
                    }
                }
                _ => node,
            }
        };
        let lifted = lift_graph(links, lift);
        Ok(drop_loops(&lifted).merge_parallel())
    }))
}

#[cfg(feature = "place")]
fn drop_loops(links: &ClaimGraph) -> ClaimGraph {
    let mut edges = BTreeMap::new();
    for edge in links.edges() {
        let distinct: BTreeSet<NodeId> = edge.ends.iter().map(|end| end.node).collect();
        if distinct.len() < 2 {
            continue;
        }
        edges.insert(edge.id, edge.clone());
    }
    pack(links.profile_name(), std::iter::empty(), edges)
}

/// Edges whose endpoints all lie in the subtree of `root`.
#[cfg(feature = "place")]
pub fn restrict_to_subtree(forest: &PlaceForest, links: &ClaimGraph, root: NodeId) -> ClaimGraph {
    let mut inside = BTreeSet::new();
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        if inside.insert(node) {
            stack.extend(forest.children_of(node));
        }
    }
    let mut edges = BTreeMap::new();
    for edge in links.edges() {
        if edge.ends.iter().all(|end| inside.contains(&end.node)) {
            edges.insert(edge.id, edge.clone());
        }
    }
    pack(links.profile_name(), inside, edges)
}

/// The bigraph a higraph was built on (INV-R-FORGET).
#[cfg(feature = "higraph")]
pub fn forget_membership(higraph: &Higraph) -> Bigraph {
    higraph.bigraph().clone()
}

/// The link hypergraph, without place (INV-R-FORGET).
#[cfg(feature = "bigraph")]
pub fn forget_place(bigraph: &Bigraph) -> ClaimGraph {
    bigraph.links().clone()
}

#[cfg(feature = "place")]
fn lift_graph(links: &ClaimGraph, lift: impl Fn(NodeId) -> NodeId) -> ClaimGraph {
    let mut edges = BTreeMap::new();
    for edge in links.edges() {
        let mut rewritten = edge.clone();
        for end in &mut rewritten.ends {
            end.node = lift(end.node);
        }
        edges.insert(edge.id, rewritten);
    }
    pack(links.profile_name(), links.nodes(), edges)
}

fn filter_edges(graph: &ClaimGraph, selector: &Selector) -> ClaimGraph {
    let mut edges = BTreeMap::new();
    for edge in graph.edges() {
        if selector.matches(&edge.claim) {
            edges.insert(edge.id, edge.clone());
        }
    }
    pack(graph.profile_name(), graph.nodes(), edges)
}

fn pack(
    name: &str,
    extra: impl IntoIterator<Item = NodeId>,
    edges: BTreeMap<NodeId, Edge>,
) -> ClaimGraph {
    let mut nodes: BTreeSet<NodeId> = extra.into_iter().collect();
    for edge in edges.values() {
        nodes.insert(edge.id);
        for end in &edge.ends {
            nodes.insert(end.node);
        }
    }
    ClaimGraph::from_parts(name, nodes, edges)
}

fn polarity_rank(polarity: Polarity) -> u8 {
    match polarity {
        Polarity::Tail => 0,
        Polarity::Head => 1,
        Polarity::Neutral => 2,
    }
}

fn neutral(node: NodeId) -> End {
    End {
        node,
        role: "n".into(),
        polarity: Polarity::Neutral,
        tags: Vec::new(),
    }
}

fn undirected(id: NodeId, left: NodeId, right: NodeId, kind: &str) -> Claim {
    Claim::new(id, RevisionId::legacy(1), SpaceId(1), Kind::new(kind)).with_endpoints(vec![
        Endpoint::new(Role::new("n"), left),
        Endpoint::new(Role::new("n"), right),
    ])
}

fn directed(id: NodeId, tail: NodeId, head: NodeId) -> Claim {
    Claim::new(id, RevisionId::legacy(1), SpaceId(1), Kind::new("link"))
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("tail"), tail).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("head"), head).with_polarity(Polarity::Head),
        ])
}

/// Deterministic id for an edge a combinator introduces.
pub fn derived_id(parts: &[u128]) -> NodeId {
    let mut hash = 0x6a09e667f3bcc909u128;
    for part in parts {
        hash ^= *part;
        hash = hash.wrapping_mul(0x100000001b3);
        hash ^= hash >> 53;
    }
    if hash == 0 {
        hash = 1;
    }
    NodeId::from_raw(hash)
}
