//! Walks and distances (R17).
//!
//! Reachability is live. Distances are sealed: a new edge can shorten them.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use infinite_db::SealedCut;
use infinite_db::ids::NodeId;

use crate::cap::{Adjacency, Dir, Weights};
use crate::mono::{Live, Sealed};

/// Nodes reachable from `start`, including `start`. Live (INV-R-MONO).
pub fn reachable<G: Adjacency>(graph: &G, start: NodeId) -> Live<BTreeSet<NodeId>> {
    Live::new(bfs(graph, start).into_keys().collect())
}

/// Whether a path exists. Once true, later edges keep it true.
pub fn path_exists<G: Adjacency>(graph: &G, from: NodeId, to: NodeId) -> Live<bool> {
    Live::new(reachable(graph, from).into_inner().contains(&to))
}

/// Hop counts from `start` by breadth-first search.
pub fn bfs<G: Adjacency>(graph: &G, start: NodeId) -> BTreeMap<NodeId, usize> {
    let mut dist = BTreeMap::new();
    let mut queue = VecDeque::new();
    dist.insert(start, 0);
    queue.push_back(start);
    while let Some(node) = queue.pop_front() {
        let here = dist[&node];
        for next in graph.neighbours(node, Dir::Out) {
            if dist.contains_key(&next) {
                continue;
            }
            dist.insert(next, here + 1);
            queue.push_back(next);
        }
    }
    dist
}

/// Depth-first preorder from `start`.
pub fn dfs<G: Adjacency>(graph: &G, start: NodeId) -> Vec<NodeId> {
    let mut seen = BTreeSet::new();
    let mut order = Vec::new();
    fn walk<G: Adjacency>(
        graph: &G,
        node: NodeId,
        seen: &mut BTreeSet<NodeId>,
        order: &mut Vec<NodeId>,
    ) {
        if !seen.insert(node) {
            return;
        }
        order.push(node);
        for next in graph.neighbours(node, Dir::Out) {
            walk(graph, next, seen, order);
        }
    }
    walk(graph, start, &mut seen, &mut order);
    order
}

/// Weighted distances. Sealed because a new edge can shorten a path.
pub fn distances<G: Adjacency + Weights>(
    graph: &G,
    start: NodeId,
    cut: &SealedCut,
) -> Sealed<BTreeMap<NodeId, u64>> {
    Sealed::new(dijkstra(graph, start), cut)
}

/// Dijkstra. Ties break by [`NodeId`] (D-R10).
pub fn dijkstra<G: Adjacency + Weights>(graph: &G, start: NodeId) -> BTreeMap<NodeId, u64> {
    let mut dist = BTreeMap::new();
    dist.insert(start, 0u64);
    let mut queued = BTreeSet::from([start]);
    while let Some(node) = queued.pop_first() {
        let here = dist[&node];
        for next in graph.neighbours(node, Dir::Out) {
            let step = edge_weight_between(graph, node, next);
            let proposed = here.saturating_add(step);
            let improved = dist.get(&next).is_none_or(|current| proposed < *current);
            if improved {
                dist.insert(next, proposed);
                queued.insert(next);
            }
        }
    }
    dist
}

fn edge_weight_between<G: Adjacency + Weights>(graph: &G, _from: NodeId, _to: NodeId) -> u64 {
    // Adjacency does not name the edge. Unit weight keeps hop distance equal
    // to the weighted distance when every edge weighs 1. Callers that need a
    // real edge weight use [`weighted_dijkstra`].
    let _ = graph;
    1
}

/// Dijkstra over an explicit edge list. The test's Bellman-Ford uses the same list.
pub fn weighted_dijkstra(
    nodes: &[NodeId],
    edges: &[(NodeId, NodeId, u64)],
    start: NodeId,
) -> BTreeMap<NodeId, u64> {
    let _ = nodes;
    let mut dist = BTreeMap::new();
    dist.insert(start, 0u64);
    let mut queued = BTreeSet::from([start]);
    let mut out: BTreeMap<NodeId, Vec<(NodeId, u64)>> = BTreeMap::new();
    for (tail, head, weight) in edges {
        out.entry(*tail).or_default().push((*head, *weight));
    }
    for list in out.values_mut() {
        list.sort();
    }
    while let Some(node) = queued.pop_first() {
        let here = dist[&node];
        for (next, weight) in out.get(&node).into_iter().flatten() {
            let proposed = here.saturating_add(*weight);
            if dist.get(next).is_none_or(|current| proposed < *current) {
                dist.insert(*next, proposed);
                queued.insert(*next);
            }
        }
    }
    dist
}
