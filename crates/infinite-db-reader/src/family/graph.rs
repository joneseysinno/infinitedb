//! Binary graphs (R9).
//!
//! A simple graph merges parallel edges, which needs the full set, so it is
//! sealed. A multigraph keeps every edge id.

use infinite_db::SealedCut;
use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;
use infinite_db::kind::Polarity;

use crate::cap::{Adjacency, Dir, Incidence, Nodes, Weights};
use crate::claim_graph::{ClaimGraph, End};
use crate::mono::Sealed;
use crate::profile::Profile;

/// A binary view over a [`ClaimGraph`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphView {
    graph: ClaimGraph,
}

impl GraphView {
    /// The underlying incidence.
    pub fn graph(&self) -> &ClaimGraph {
        &self.graph
    }
}

/// Undirected or directed binary edges with parallel edges merged.
pub fn simple_graph(claims: &[Claim], profile: &Profile, cut: &SealedCut) -> Sealed<GraphView> {
    let graph = ClaimGraph::from_claims(claims, profile).merge_parallel();
    Sealed::new(GraphView { graph }, cut)
}

/// Every binary edge, including parallels.
pub fn multi_graph(claims: &[Claim], profile: &Profile) -> GraphView {
    GraphView {
        graph: ClaimGraph::from_claims(claims, profile),
    }
}

impl Nodes for GraphView {
    fn nodes(&self) -> Vec<NodeId> {
        self.graph.nodes()
    }
    fn has_node(&self, id: NodeId) -> bool {
        self.graph.has_node(id)
    }
}

impl Incidence for GraphView {
    fn incident_edges(&self, node: NodeId) -> &[NodeId] {
        self.graph.incident_edges(node)
    }
    fn endpoints_of(&self, edge: NodeId) -> &[End] {
        self.graph.endpoints_of(edge)
    }
}

impl Weights for GraphView {
    fn weight_of(&self, edge: NodeId) -> u64 {
        self.graph.weight_of(edge)
    }
}

impl Adjacency for GraphView {
    fn neighbours(&self, node: NodeId, dir: Dir) -> Vec<NodeId> {
        binary_neighbours(&self.graph, node, dir)
    }
}

pub(crate) fn binary_neighbours(graph: &ClaimGraph, node: NodeId, dir: Dir) -> Vec<NodeId> {
    let mut found = std::collections::BTreeSet::new();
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
            if side_matches(dir, &mine, end.polarity) {
                found.insert(end.node);
            }
        }
    }
    found.into_iter().collect()
}

fn side_matches(dir: Dir, mine: &[Polarity], other: Polarity) -> bool {
    match dir {
        Dir::Both => true,
        Dir::Out => {
            mine.iter()
                .any(|polarity| matches!(polarity, Polarity::Tail | Polarity::Neutral))
                && matches!(other, Polarity::Head | Polarity::Neutral)
        }
        Dir::In => {
            mine.iter()
                .any(|polarity| matches!(polarity, Polarity::Head | Polarity::Neutral))
                && matches!(other, Polarity::Tail | Polarity::Neutral)
        }
    }
}
