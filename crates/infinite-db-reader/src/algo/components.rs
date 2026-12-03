//! Components, topological order, and cycles (R18). All sealed.

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::SealedCut;
use infinite_db::ids::NodeId;

use crate::cap::{Adjacency, Dir, Incidence};
use crate::mono::Sealed;

/// Weak components: nodes that share a hyperedge, plus isolated nodes.
pub fn weak_components<G: Incidence>(graph: &G, cut: &SealedCut) -> Sealed<Vec<Vec<NodeId>>> {
    let mut parent: BTreeMap<NodeId, NodeId> = BTreeMap::new();
    for node in graph.nodes() {
        parent.insert(node, node);
    }
    fn find(parent: &mut BTreeMap<NodeId, NodeId>, node: NodeId) -> NodeId {
        let current = parent.get(&node).copied().unwrap_or(node);
        if current == node {
            return node;
        }
        let root = find(parent, current);
        parent.insert(node, root);
        root
    }
    fn unite(parent: &mut BTreeMap<NodeId, NodeId>, left: NodeId, right: NodeId) {
        let a = find(parent, left);
        let b = find(parent, right);
        if a == b {
            return;
        }
        let (root, child) = if a < b { (a, b) } else { (b, a) };
        parent.insert(child, root);
    }
    let mut seen_edges = BTreeSet::new();
    for node in graph.nodes() {
        for edge in graph.incident_edges(node) {
            if !seen_edges.insert(*edge) {
                continue;
            }
            let ends = graph.endpoints_of(*edge);
            if let Some(first) = ends.first() {
                for end in ends.iter().skip(1) {
                    unite(&mut parent, first.node, end.node);
                }
            }
        }
    }
    let mut groups: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
    let nodes = graph.nodes();
    for node in nodes {
        let root = find(&mut parent, node);
        groups.entry(root).or_default().push(node);
    }
    let mut components: Vec<Vec<NodeId>> = groups.into_values().collect();
    for component in &mut components {
        component.sort();
    }
    components.sort_by_key(|component| component[0]);
    Sealed::new(components, cut)
}

/// Strong components of the directed adjacency (Tarjan). Members and components are sorted.
pub fn strong_components<G: Adjacency>(graph: &G, cut: &SealedCut) -> Sealed<Vec<Vec<NodeId>>> {
    let nodes = graph.nodes();
    let mut index = BTreeMap::new();
    let mut low = BTreeMap::new();
    let mut on_stack = BTreeSet::new();
    let mut stack = Vec::new();
    let mut next = 0usize;
    let mut components = Vec::new();
    #[allow(clippy::too_many_arguments)]
    fn walk<G: Adjacency>(
        graph: &G,
        node: NodeId,
        index: &mut BTreeMap<NodeId, usize>,
        low: &mut BTreeMap<NodeId, usize>,
        on_stack: &mut BTreeSet<NodeId>,
        stack: &mut Vec<NodeId>,
        next: &mut usize,
        components: &mut Vec<Vec<NodeId>>,
    ) {
        index.insert(node, *next);
        low.insert(node, *next);
        *next += 1;
        stack.push(node);
        on_stack.insert(node);
        for next_node in graph.neighbours(node, Dir::Out) {
            if !index.contains_key(&next_node) {
                walk(
                    graph, next_node, index, low, on_stack, stack, next, components,
                );
                let candidate = low[&next_node];
                if candidate < low[&node] {
                    low.insert(node, candidate);
                }
            } else if on_stack.contains(&next_node) && index[&next_node] < low[&node] {
                low.insert(node, index[&next_node]);
            }
        }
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
    }
    for node in nodes {
        if !index.contains_key(&node) {
            walk(
                graph,
                node,
                &mut index,
                &mut low,
                &mut on_stack,
                &mut stack,
                &mut next,
                &mut components,
            );
        }
    }
    components.sort_by_key(|component| component[0]);
    Sealed::new(components, cut)
}

/// Kahn topological order. `Err` lists the nodes still on a cycle.
pub fn topological<G: Adjacency>(
    graph: &G,
    cut: &SealedCut,
) -> Sealed<Result<Vec<NodeId>, Vec<NodeId>>> {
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
    Sealed::new(result, cut)
}

/// Directed cycles as the nodes topological sort could not place.
pub fn cycle_nodes<G: Adjacency>(graph: &G, cut: &SealedCut) -> Sealed<Vec<NodeId>> {
    let sorted = topological(graph, cut);
    let nodes = match sorted.value() {
        Ok(_) => Vec::new(),
        Err(nodes) => nodes.clone(),
    };
    Sealed::new(nodes, sorted.cut())
}
