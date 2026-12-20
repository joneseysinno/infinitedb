//! Components, topological order, and cycles (R18). All sealed.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use infinite_db::ids::NodeId;

use crate::cap::{Adjacency, Dir, Incidence};
use crate::mono::Sealed;

/// Weak components: nodes that share a hyperedge, plus isolated nodes.
pub fn weak_components<G: Incidence>(sealed: &Sealed<G>) -> Sealed<Vec<Vec<NodeId>>> {
    let graph = sealed.value();
    let mut sets = UnionFind::default();
    let mut seen_edges = BTreeSet::new();
    for node in graph.nodes() {
        for edge in graph.incident_edges(node) {
            if !seen_edges.insert(*edge) {
                continue;
            }
            let ends = graph.endpoints_of(*edge);
            if let Some(first) = ends.first() {
                for end in ends.iter().skip(1) {
                    sets.unite(first.node, end.node);
                }
            }
        }
    }
    let mut groups: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
    let nodes = graph.nodes();
    for node in nodes {
        let root = sets.find(node);
        groups.entry(root).or_default().push(node);
    }
    let mut components: Vec<Vec<NodeId>> = groups.into_values().collect();
    for component in &mut components {
        component.sort();
    }
    components.sort_by_key(|component| component[0]);
    sealed.map_ref(|_| components)
}

/// Strong components of the directed adjacency (Tarjan). Members and components are sorted.
pub fn strong_components<G: Adjacency>(sealed: &Sealed<G>) -> Sealed<Vec<Vec<NodeId>>> {
    let graph = sealed.value();
    let nodes = graph.nodes();
    let mut index: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut low: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut on_stack = BTreeSet::new();
    let mut stack = Vec::new();
    let mut next = 0usize;
    let mut components = Vec::new();
    // Iterative Tarjan: each frame is a node and its remaining out-neighbours,
    // so a deep chain costs heap, not call stack (M1).
    let mut frames: Vec<(NodeId, std::vec::IntoIter<NodeId>)> = Vec::new();
    for root in nodes {
        if index.contains_key(&root) {
            continue;
        }
        index.insert(root, next);
        low.insert(root, next);
        next += 1;
        stack.push(root);
        on_stack.insert(root);
        frames.push((root, graph.neighbours(root, Dir::Out).into_iter()));
        while let Some((node, rest)) = frames.last_mut() {
            let node = *node;
            if let Some(child) = rest.next() {
                match index.entry(child) {
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        slot.insert(next);
                        low.insert(child, next);
                        next += 1;
                        stack.push(child);
                        on_stack.insert(child);
                        frames.push((child, graph.neighbours(child, Dir::Out).into_iter()));
                    }
                    std::collections::btree_map::Entry::Occupied(seen) => {
                        let seen = *seen.get();
                        if on_stack.contains(&child) && seen < low[&node] {
                            low.insert(node, seen);
                        }
                    }
                }
                continue;
            }
            frames.pop();
            if low[&node] == index[&node] {
                let mut component = Vec::new();
                while let Some(popped) = stack.pop() {
                    on_stack.remove(&popped);
                    component.push(popped);
                    if popped == node {
                        break;
                    }
                }
                component.sort();
                components.push(component);
            }
            if let Some((parent, _)) = frames.last() {
                let candidate = low[&node];
                if candidate < low[parent] {
                    low.insert(*parent, candidate);
                }
            }
        }
    }
    components.sort_by_key(|component| component[0]);
    sealed.map_ref(|_| components)
}

/// Kahn topological order. `Err` lists the nodes still on a cycle.
pub fn topological<G: Adjacency>(sealed: &Sealed<G>) -> Sealed<Result<Vec<NodeId>, Vec<NodeId>>> {
    let graph = sealed.value();
    let nodes = graph.nodes();
    let mut indegree: BTreeMap<NodeId, usize> = nodes.iter().map(|node| (*node, 0)).collect();
    for node in &nodes {
        for next in graph.neighbours(*node, Dir::Out) {
            *indegree.entry(next).or_default() += 1;
            indegree.entry(*node).or_default();
        }
    }
    let mut ready: BTreeSet<NodeId> = indegree
        .iter()
        .filter(|(_, degree)| **degree == 0)
        .map(|(node, _)| *node)
        .collect();
    let mut order = Vec::new();
    while let Some(node) = ready.pop_first() {
        order.push(node);
        for next in graph.neighbours(node, Dir::Out) {
            let degree = indegree.get_mut(&next).expect("node");
            *degree -= 1;
            if *degree == 0 {
                ready.insert(next);
            }
        }
    }
    let result = if order.len() == indegree.len() {
        Ok(order)
    } else {
        let placed: BTreeSet<NodeId> = order.into_iter().collect();
        let mut rest: Vec<NodeId> = indegree
            .keys()
            .copied()
            .filter(|node| !placed.contains(node))
            .collect();
        rest.sort();
        Err(rest)
    };
    sealed.map_ref(|_| result)
}

/// Directed cycles as the nodes topological sort could not place.
pub fn cycle_nodes<G: Adjacency>(graph: &Sealed<G>) -> Sealed<Vec<NodeId>> {
    topological(graph).map(|result| match result {
        Ok(_) => Vec::new(),
        Err(nodes) => nodes,
    })
}

/// Union-find with union by rank and path halving. Both keep every
/// operation iterative and near-constant, however long the chains (M1).
#[derive(Default)]
struct UnionFind {
    parent: HashMap<NodeId, NodeId>,
    rank: HashMap<NodeId, u32>,
}

impl UnionFind {
    fn find(&mut self, node: NodeId) -> NodeId {
        let mut current = node;
        loop {
            let parent = *self.parent.entry(current).or_insert(current);
            if parent == current {
                return current;
            }
            let grand = *self.parent.entry(parent).or_insert(parent);
            self.parent.insert(current, grand);
            current = grand;
        }
    }

    fn unite(&mut self, left: NodeId, right: NodeId) {
        let a = self.find(left);
        let b = self.find(right);
        if a == b {
            return;
        }
        let rank_a = self.rank.get(&a).copied().unwrap_or(0);
        let rank_b = self.rank.get(&b).copied().unwrap_or(0);
        let (root, child) = if rank_a >= rank_b { (a, b) } else { (b, a) };
        self.parent.insert(child, root);
        if rank_a == rank_b {
            *self.rank.entry(root).or_insert(0) += 1;
        }
    }
}

/// Cycles a depth-first walk closes, each as its sorted members, the list
/// sorted and deduped. Walks `starts` in order and each node's edges in
/// list order. Iterative, with the on-stack position kept in a map, so a
/// chain of any depth neither overflows the stack nor costs O(depth²) (M1).
#[cfg_attr(not(feature = "place"), allow(dead_code))]
pub(crate) fn back_edge_cycles(
    edges: &BTreeMap<NodeId, Vec<NodeId>>,
    starts: impl IntoIterator<Item = NodeId>,
) -> Vec<Vec<NodeId>> {
    const DONE: u8 = 2;
    let mut color: HashMap<NodeId, u8> = HashMap::new();
    let mut position: HashMap<NodeId, usize> = HashMap::new();
    let mut path: Vec<NodeId> = Vec::new();
    let mut frames: Vec<(NodeId, usize)> = Vec::new();
    let mut found = Vec::new();
    for start in starts {
        if color.contains_key(&start) {
            continue;
        }
        color.insert(start, 1);
        position.insert(start, path.len());
        path.push(start);
        frames.push((start, 0));
        while let Some(frame) = frames.last_mut() {
            let (node, at) = *frame;
            frame.1 += 1;
            let Some(&child) = edges.get(&node).and_then(|list| list.get(at)) else {
                frames.pop();
                path.pop();
                position.remove(&node);
                color.insert(node, DONE);
                continue;
            };
            match color.get(&child).copied() {
                Some(DONE) => {}
                Some(_) => {
                    let mut cycle = path[position[&child]..].to_vec();
                    cycle.sort();
                    cycle.dedup();
                    found.push(cycle);
                }
                None => {
                    color.insert(child, 1);
                    position.insert(child, path.len());
                    path.push(child);
                    frames.push((child, 0));
                }
            }
        }
    }
    found.sort();
    found.dedup();
    found
}
