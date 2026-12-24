//! Hypergraphs (R10, D-R11).
//!
//! An edge may name another edge as an endpoint. Adjacency follows the
//! profile's expansion: star (lossless), clique, or tail × head.

use std::collections::BTreeSet;

use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;

use crate::cap::{Adjacency, Dir, Incidence, Nodes, Weights, default_out_edges};
use crate::claim_graph::{ClaimGraph, End};
use crate::mono::Sealed;
use crate::profile::{Expansion, Profile};
use crate::source::Admitted;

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

/// Build a hypergraph view. Parallel hyperedges are kept. The result is live.
pub fn read(claims: &[Claim], profile: &Profile) -> HyperView {
    HyperView {
        graph: ClaimGraph::from_claims(claims, profile),
        expansion: profile.expansion,
    }
}

/// [`read`] sealed at the cut that admitted `claims`.
pub fn read_sealed(admitted: &Admitted, profile: &Profile) -> Sealed<HyperView> {
    Sealed::new(read(admitted.claims(), profile), admitted.cut())
}

impl Nodes for HyperView {
    fn nodes(&self) -> Vec<NodeId> {
        let mut nodes: BTreeSet<NodeId> = self.graph.nodes().into_iter().collect();
        if self.expansion == Expansion::Star {
            for edge in self.graph.edges() {
                nodes.insert(edge.id);
            }
        }
        nodes.into_iter().collect()
    }
    fn has_node(&self, id: NodeId) -> bool {
        self.graph.has_node(id)
            || (self.expansion == Expansion::Star && self.graph.edge(id).is_some())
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
    fn out_edges(&self, node: NodeId, dir: Dir) -> Vec<(NodeId, NodeId)> {
        match self.expansion {
            Expansion::Star => star_out(&self.graph, node),
            Expansion::Clique => default_out_edges(self, node, Dir::Both),
            Expansion::Directed => default_out_edges(self, node, dir),
        }
    }

    fn by_ends(&self, dir: Dir) -> Option<Dir> {
        match self.expansion {
            Expansion::Star => None,
            Expansion::Clique => Some(Dir::Both),
            Expansion::Directed => Some(dir),
        }
    }
}

fn star_out(graph: &ClaimGraph, node: NodeId) -> Vec<(NodeId, NodeId)> {
    let mut found = BTreeSet::new();
    if let Some(edge) = graph.edge(node) {
        for end in &edge.ends {
            if end.node != node {
                found.insert((node, end.node));
            }
        }
    }
    for edge in graph.incident_edges(node) {
        if *edge != node {
            found.insert((*edge, *edge));
        }
    }
    found.into_iter().collect()
}
