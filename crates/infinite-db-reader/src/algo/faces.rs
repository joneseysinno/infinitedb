//! k-faces of an incidence view (D-R15).
//!
//! An n-ary edge is an (n−1)-simplex. `faces(k)` yields the k-subsets, which
//! are the (k−1)-faces.

use std::collections::BTreeSet;

use infinite_db::ids::NodeId;

use crate::cap::Incidence;
use crate::mono::Live;

/// One face: the edge it came from and the endpoint subset.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Face {
    /// Source edge.
    pub edge: NodeId,
    /// Endpoints of the face, sorted.
    pub nodes: Vec<NodeId>,
}

/// (k−1)-faces of every edge. A 3-ary edge has three pairs (`k = 2`) and three singletons (`k = 1`).
pub fn faces<G: Incidence>(graph: &G, k: usize) -> Live<Vec<Face>> {
    let mut found = BTreeSet::new();
    let mut seen = BTreeSet::new();
    for node in graph.nodes() {
        for edge in graph.incident_edges(node) {
            if !seen.insert(*edge) {
                continue;
            }
            let mut endpoints: Vec<NodeId> = graph
                .endpoints_of(*edge)
                .iter()
                .map(|end| end.node)
                .collect();
            endpoints.sort();
            endpoints.dedup();
            if k == 0 || k > endpoints.len() {
                continue;
            }
            choose(edge, &endpoints, k, 0, &mut Vec::new(), &mut found);
        }
    }
    Live::new(found.into_iter().collect())
}

fn choose(
    edge: &NodeId,
    endpoints: &[NodeId],
    k: usize,
    start: usize,
    picked: &mut Vec<NodeId>,
    found: &mut BTreeSet<Face>,
) {
    if picked.len() == k {
        found.insert(Face {
            edge: *edge,
            nodes: picked.clone(),
        });
        return;
    }
    for index in start..endpoints.len() {
        picked.push(endpoints[index]);
        choose(edge, endpoints, k, index + 1, picked, found);
        picked.pop();
    }
}
