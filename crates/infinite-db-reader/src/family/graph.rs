//! Binary graphs (R9).
//!
//! A simple graph merges parallel edges, which needs the full set, so it is
//! sealed. A multigraph keeps every edge id.

use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;

use crate::cap::{Adjacency, Dir, Incidence, Nodes, Weights};
use crate::claim_graph::{ClaimGraph, End};
use crate::mono::Sealed;
use crate::profile::Profile;
use crate::source::Admitted;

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
pub fn simple_graph(admitted: &Admitted, profile: &Profile) -> Sealed<GraphView> {
    let graph = ClaimGraph::from_claims(admitted.claims(), profile).merge_parallel();
    Sealed::new(GraphView { graph }, admitted.cut())
}

/// Every binary edge, including parallels. The result is live.
pub fn multi_graph(claims: &[Claim], profile: &Profile) -> GraphView {
    GraphView {
        graph: ClaimGraph::from_claims(claims, profile),
    }
}

/// [`multi_graph`] sealed at the cut that admitted `claims`.
pub fn multi_graph_sealed(admitted: &Admitted, profile: &Profile) -> Sealed<GraphView> {
    Sealed::new(multi_graph(admitted.claims(), profile), admitted.cut())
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
    fn by_ends(&self, dir: Dir) -> Option<Dir> {
        Some(dir)
    }
}
