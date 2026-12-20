//! Walks and distances (R17).
//!
//! Reachability is live. Distances are sealed: a new edge can shorten them.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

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

/// Hop counts from `start` along outgoing edges.
pub fn bfs<G: Adjacency>(graph: &G, start: NodeId) -> BTreeMap<NodeId, usize> {
    bfs_dir(graph, start, Dir::Out)
}

/// Hop counts from `start` in `dir`.
pub fn bfs_dir<G: Adjacency>(graph: &G, start: NodeId, dir: Dir) -> BTreeMap<NodeId, usize> {
    let mut dist = BTreeMap::new();
    let mut queue = VecDeque::new();
    dist.insert(start, 0);
    queue.push_back(start);
    while let Some(node) = queue.pop_front() {
        let here = dist[&node];
        for next in graph.neighbours(node, dir) {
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
    // Iterative, so a deep chain costs heap, not call stack (M1).
    let mut seen = BTreeSet::new();
    let mut order = vec![start];
    seen.insert(start);
    let mut frames = vec![graph.neighbours(start, Dir::Out).into_iter()];
    while let Some(rest) = frames.last_mut() {
        match rest.next() {
            Some(next) if seen.insert(next) => {
                order.push(next);
                frames.push(graph.neighbours(next, Dir::Out).into_iter());
            }
            Some(_) => {}
            None => {
                frames.pop();
            }
        }
    }
    order
}

/// Weighted distances. Sealed because a new edge can shorten a path.
///
/// The cut is the one on `graph`. A caller cannot stamp another (D-R7).
pub fn distances<G: Adjacency + Weights>(
    graph: &Sealed<G>,
    start: NodeId,
) -> Sealed<BTreeMap<NodeId, u64>> {
    graph.map_ref(|graph| dijkstra(graph, start))
}

/// Dijkstra over [`Adjacency::out_edges`]. The heap key is `(distance, NodeId)` (D-R10).
pub fn dijkstra<G: Adjacency + Weights>(graph: &G, start: NodeId) -> BTreeMap<NodeId, u64> {
    let mut dist = BTreeMap::new();
    dist.insert(start, 0u64);
    let mut heap = BinaryHeap::new();
    heap.push(Reverse((0u64, start)));
    while let Some(Reverse((here, node))) = heap.pop() {
        if dist.get(&node).is_some_and(|current| *current < here) {
            continue;
        }
        for (edge, next) in graph.out_edges(node, Dir::Out) {
            let step = graph.weight_of(edge);
            let proposed = here.saturating_add(step);
            if dist.get(&next).is_none_or(|current| proposed < *current) {
                dist.insert(next, proposed);
                heap.push(Reverse((proposed, next)));
            }
        }
    }
    dist
}
