//! Components, topological order, and cycles (R18). All sealed.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use infinite_db::ids::NodeId;

use crate::algo::fan::Fans;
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
    const UNSEEN: usize = usize::MAX;
    let graph = Fans::read(sealed.value(), Dir::Out);
    let nodes = graph.ids.len();
    // An edge is a stop of its own, numbered after the nodes. That joins no
    // nodes that are not joined already: node, edge, node is one step.
    let steps = |at: usize| -> &[u32] {
        match at.checked_sub(nodes) {
            None => &graph.out[at],
            Some(fan) => &graph.fans[fan].exits,
        }
    };
    let stops = nodes + graph.fans.len();
    let mut index = vec![UNSEEN; stops];
    let mut low = vec![UNSEEN; stops];
    let mut on_stack = vec![false; stops];
    let mut stack = Vec::new();
    let mut next = 0usize;
    let mut components = Vec::new();
    // Iterative: each frame is a stop and how many of its steps were taken,
    // so a deep chain costs heap, not call stack (M1).
    let mut frames: Vec<(usize, usize)> = Vec::new();
    for root in 0..nodes {
        if index[root] != UNSEEN {
            continue;
        }
        let mut arrived = Some(root);
        loop {
            if let Some(stop) = arrived.take() {
                index[stop] = next;
                low[stop] = next;
                next += 1;
                stack.push(stop);
                on_stack[stop] = true;
                frames.push((stop, 0));
            }
            let Some((stop, taken)) = frames.last_mut() else {
                break;
            };
            let stop = *stop;
            if let Some(step) = steps(stop).get(*taken) {
                *taken += 1;
                let child = *step as usize + if stop < nodes { nodes } else { 0 };
                if index[child] == UNSEEN {
                    arrived = Some(child);
                } else if on_stack[child] {
                    low[stop] = low[stop].min(index[child]);
                }
                continue;
            }
            frames.pop();
            if low[stop] == index[stop] {
                let mut component = Vec::new();
                while let Some(popped) = stack.pop() {
                    on_stack[popped] = false;
                    if popped < nodes {
                        component.push(popped as u32);
                    }
                    if popped == stop {
                        break;
                    }
                }
                if !component.is_empty() {
                    components.push(graph.named(component));
                }
            }
            if let Some((parent, _)) = frames.last() {
                low[*parent] = low[*parent].min(low[stop]);
            }
        }
    }
    components.sort_by_key(|component| component[0]);
    sealed.map_ref(|_| components)
}

/// Kahn topological order. `Err` lists the nodes still on a cycle.
pub fn topological<G: Adjacency>(sealed: &Sealed<G>) -> Sealed<Result<Vec<NodeId>, Vec<NodeId>>> {
    let graph = Fans::read(sealed.value(), Dir::Out);
    // Of each edge: how many nodes that enter it are not placed yet, and the
    // exclusive or of their positions, which is the last one when one is left.
    let mut waiting = vec![(0u32, 0u32); graph.fans.len()];
    for (node, out) in graph.out.iter().enumerate() {
        for fan in out {
            let (left, last) = &mut waiting[*fan as usize];
            *left += 1;
            *last ^= node as u32;
        }
    }
    // Of each node: how many edges lead to it from an unplaced node other
    // than itself.
    let mut held = vec![0u32; graph.ids.len()];
    for (fan, (left, last)) in graph.fans.iter().zip(&waiting) {
        for exit in &fan.exits {
            if *left > 1 || (*left == 1 && last != exit) {
                held[*exit as usize] += 1;
            }
        }
    }
    let mut ready: BTreeSet<(NodeId, u32)> = (0..graph.ids.len())
        .filter(|node| held[*node] == 0)
        .map(|node| (graph.ids[node], node as u32))
        .collect();
    let mut placed = vec![false; graph.ids.len()];
    let mut order = Vec::new();
    while let Some((id, node)) = ready.pop_first() {
        order.push(id);
        placed[node as usize] = true;
        let mut release = |exit: u32| {
            held[exit as usize] -= 1;
            if held[exit as usize] == 0 {
                ready.insert((graph.ids[exit as usize], exit));
            }
        };
        for fan in &graph.out[node as usize] {
            let (left, last) = &mut waiting[*fan as usize];
            *left -= 1;
            *last ^= node;
            let exits = &graph.fans[*fan as usize].exits;
            match *left {
                0 => exits
                    .iter()
                    .filter(|exit| **exit != node)
                    .for_each(|exit| release(*exit)),
                1 if exits.binary_search(last).is_ok() => release(*last),
                _ => {}
            }
        }
    }
    let result = if order.len() == graph.ids.len() {
        Ok(order)
    } else {
        Err(graph.named((0..graph.ids.len() as u32).filter(|node| !placed[*node as usize])))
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
