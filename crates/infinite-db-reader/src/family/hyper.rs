//! Hypergraphs (R10, D-R11).
//!
//! An edge may name another edge as an endpoint. Adjacency follows the
//! profile's expansion: star (lossless), clique, or tail × head.

use std::collections::BTreeSet;

use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;
use infinite_db::kind::Polarity;

use crate::cap::{Adjacency, Dir, Incidence, Nodes, Weights};
use crate::claim_graph::{ClaimGraph, End};
use crate::profile::{Expansion, Profile};

/// An n-ary view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HyperView {
    graph: ClaimGraph,
    expansion: Expansion,
}

impl HyperView {
    /// The underlying incidence.
    pub fn graph(&self) -> &ClaimGraph {
        &self.graph
    }

    /// The expansion this view uses for [`Adjacency`].
    pub fn expansion(&self) -> Expansion {
        self.expansion
    }
}

/// Build a hypergraph view. Parallel hyperedges are kept.
pub fn read(claims: &[Claim], profile: &Profile) -> HyperView {
    HyperView {
        graph: ClaimGraph::from_claims(claims, profile),
        expansion: profile.expansion,
    }
}

impl Nodes for HyperView {
    fn nodes(&self) -> Vec<NodeId> {
        self.graph.nodes()
    }
    fn has_node(&self, id: NodeId) -> bool {
        self.graph.has_node(id)
    }
}

impl Incidence for HyperView {
    fn incident_edges(&self, node: NodeId) -> &[NodeId] {
        self.graph.incident_edges(node)
    }
    fn endpoints_of(&self, edge: NodeId) -> &[End] {
        self.graph.endpoints_of(edge)
    }
}

impl Weights for HyperView {
    fn weight_of(&self, edge: NodeId) -> u64 {
        self.graph.weight_of(edge)
    }
}

impl Adjacency for HyperView {
    fn neighbours(&self, node: NodeId, dir: Dir) -> Vec<NodeId> {
        match self.expansion {
            Expansion::Star => star_neighbours(&self.graph, node),
            Expansion::Clique => clique_neighbours(&self.graph, node),
            Expansion::Directed => directed_neighbours(&self.graph, node, dir),
        }
    }
}

fn star_neighbours(graph: &ClaimGraph, node: NodeId) -> Vec<NodeId> {
    let mut found = BTreeSet::new();
    if let Some(edge) = graph.edge(node) {
        for end in &edge.ends {
            found.insert(end.node);
        }
    }
    for edge in graph.incident_edges(node) {
        found.insert(*edge);
    }
    found.remove(&node);
    found.into_iter().collect()
}

fn clique_neighbours(graph: &ClaimGraph, node: NodeId) -> Vec<NodeId> {
    let mut found = BTreeSet::new();
    let edges = graph.incident_edges(node).to_vec();
    for edge in edges {
        for end in graph.endpoints_of(edge) {
            if end.node != node {
                found.insert(end.node);
            }
        }
    }
    found.into_iter().collect()
}

fn directed_neighbours(graph: &ClaimGraph, node: NodeId, dir: Dir) -> Vec<NodeId> {
    let mut found = BTreeSet::new();
    let edges = graph.incident_edges(node).to_vec();
    for edge in edges {
        let ends = graph.endpoints_of(edge).to_vec();
        let mine: Vec<Polarity> = ends
            .iter()
            .filter(|end| end.node == node)
            .map(|end| end.polarity)
            .collect();
        for end in &ends {
            if end.node == node {
                continue;
            }
            let out = mine.contains(&Polarity::Tail) && end.polarity == Polarity::Head;
            let inn = mine.contains(&Polarity::Head) && end.polarity == Polarity::Tail;
            let either = mine.contains(&Polarity::Neutral) || end.polarity == Polarity::Neutral;
            let keep = match dir {
                Dir::Out => out || either,
                Dir::In => inn || either,
                Dir::Both => out || inn || either,
            };
            if keep {
                found.insert(end.node);
            }
        }
    }
    found.into_iter().collect()
}
