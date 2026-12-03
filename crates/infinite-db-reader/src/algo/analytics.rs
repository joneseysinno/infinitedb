//! Center, periphery, constellations, modularity (R19).
//!
//! Communities are label propagation with id-ordered updates. A node keeps its
//! label on a tie. That keeps a path of five as one constellation and lets a
//! heavier edge pull a boundary node.

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::SealedCut;
use infinite_db::ids::NodeId;

use crate::cap::{Adjacency, Dir, Nodes, Weights};
use crate::mono::Sealed;

/// Per-component center and periphery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComponentCenters {
    /// Component members, sorted.
    pub members: Vec<NodeId>,
    /// Minimum eccentricity.
    pub center: Vec<NodeId>,
    /// Maximum eccentricity.
    pub periphery: Vec<NodeId>,
}

/// Modularity of a partition. Undefined when the graph has no edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Modularity {
    /// No edges, or no nodes.
    Undefined,
    /// `num / den` in lowest terms. This is Q.
    Ratio {
        /// Signed numerator.
        num: i64,
        /// Positive denominator.
        den: u64,
    },
}

/// Center and periphery of each undirected component.
pub fn center_periphery<G: Adjacency>(graph: &G, cut: &SealedCut) -> Sealed<Vec<ComponentCenters>> {
    let mut seen = BTreeSet::new();
    let mut rows = Vec::new();
    for start in graph.nodes() {
        if !seen.insert(start) {
            continue;
        }
        let mut members = vec![start];
        let mut stack = vec![start];
        while let Some(node) = stack.pop() {
            for next in graph.neighbours(node, Dir::Both) {
                if seen.insert(next) {
                    members.push(next);
                    stack.push(next);
                }
            }
        }
        members.sort();
        let mut ecc = BTreeMap::new();
        for member in &members {
            let dist = crate::algo::traverse::bfs(graph, *member);
            let eccentricity = members
                .iter()
                .filter_map(|other| dist.get(other))
                .copied()
                .max()
                .unwrap_or(0);
            ecc.insert(*member, eccentricity);
        }
        let min = ecc.values().copied().min().unwrap_or(0);
        let max = ecc.values().copied().max().unwrap_or(0);
        let center = ecc
            .iter()
            .filter(|(_, value)| **value == min)
            .map(|(node, _)| *node)
            .collect();
        let periphery = ecc
            .iter()
            .filter(|(_, value)| **value == max)
            .map(|(node, _)| *node)
            .collect();
        rows.push(ComponentCenters {
            members,
            center,
            periphery,
        });
    }
    rows.sort_by_key(|row| row.members[0]);
    Sealed::new(rows, cut)
}

/// Label-propagation communities. Each community is sorted. Communities are sorted by first id.
pub fn constellations<G: Adjacency + Weights>(
    graph: &G,
    cut: &SealedCut,
) -> Sealed<Vec<Vec<NodeId>>> {
    let nodes = graph.nodes();
    let mut label: BTreeMap<NodeId, NodeId> = nodes.iter().map(|node| (*node, *node)).collect();
    for _ in 0..nodes.len().max(1) {
        let mut changed = false;
        for node in &nodes {
            let mut weight: BTreeMap<NodeId, u64> = BTreeMap::new();
            for next in graph.neighbours(*node, Dir::Both) {
                let next_label = label[&next];
                *weight.entry(next_label).or_default() += 1;
            }
            let current = label[node];
            let current_weight = weight.get(&current).copied().unwrap_or(0);
            let best = weight
                .iter()
                .max_by(|left, right| left.1.cmp(right.1).then(right.0.cmp(left.0)))
                .map(|(label, weight)| (*label, *weight));
            if let Some((best_label, best_weight)) = best {
                if best_weight > current_weight {
                    label.insert(*node, best_label);
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }
    let mut groups: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
    for node in nodes {
        groups.entry(label[&node]).or_default().push(node);
    }
    let mut communities: Vec<Vec<NodeId>> = groups.into_values().collect();
    for community in &mut communities {
        community.sort();
    }
    communities.sort_by_key(|community| community[0]);
    Sealed::new(communities, cut)
}

/// Communities from link weights. Heavier edges keep a boundary node.
pub fn weighted_constellations(
    graph: &crate::claim_graph::ClaimGraph,
    cut: &SealedCut,
) -> Sealed<Vec<Vec<NodeId>>> {
    use crate::cap::Incidence;
    let nodes = graph.nodes();
    let mut label: BTreeMap<NodeId, NodeId> = nodes.iter().map(|node| (*node, *node)).collect();
    for _ in 0..nodes.len().max(1) {
        let mut changed = false;
        for node in &nodes {
            let mut weight: BTreeMap<NodeId, u64> = BTreeMap::new();
            for edge in graph.incident_edges(*node) {
                let step = graph.weight_of(*edge).max(1);
                for end in graph.endpoints_of(*edge) {
                    if end.node == *node {
                        continue;
                    }
                    let next_label = label[&end.node];
                    *weight.entry(next_label).or_default() += step;
                }
            }
            let current = label[node];
            let current_weight = weight.get(&current).copied().unwrap_or(0);
            let best = weight
                .iter()
                .max_by(|left, right| left.1.cmp(right.1).then(right.0.cmp(left.0)));
            if let Some((best_label, best_weight)) = best {
                if *best_weight > current_weight {
                    label.insert(*node, *best_label);
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }
    let mut groups: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
    for node in nodes {
        groups.entry(label[&node]).or_default().push(node);
    }
    let mut communities: Vec<Vec<NodeId>> = groups.into_values().collect();
    for community in &mut communities {
        community.sort();
    }
    communities.sort_by_key(|community| community[0]);
    Sealed::new(communities, cut)
}

/// Modularity of `partition`. Undefined when the graph has no edges.
pub fn modularity<G: Adjacency>(graph: &G, partition: &[Vec<NodeId>]) -> Modularity {
    let mut degree: BTreeMap<NodeId, u64> = BTreeMap::new();
    let mut edges: BTreeSet<(NodeId, NodeId)> = BTreeSet::new();
    for node in graph.nodes() {
        for next in graph.neighbours(node, Dir::Both) {
            if node < next {
                edges.insert((node, next));
            } else if next < node {
                edges.insert((next, node));
            }
            *degree.entry(node).or_default() += 1;
        }
    }
    let m = edges.len() as u64;
    if m == 0 {
        return Modularity::Undefined;
    }
    let twom = 2 * m;
    let mut num: i128 = 0;
    for block in partition {
        let set: BTreeSet<NodeId> = block.iter().copied().collect();
        let mut internal = 0i128;
        for (left, right) in &edges {
            if set.contains(left) && set.contains(right) {
                internal += 2;
            }
        }
        let degree_sum: i128 = set
            .iter()
            .map(|node| i128::from(degree.get(node).copied().unwrap_or(0)))
            .sum();
        num += internal * i128::from(twom) - degree_sum * degree_sum;
    }
    let den = i128::from(twom) * i128::from(twom);
    let (num, den) = reduce(num, den);
    Modularity::Ratio {
        num: num as i64,
        den: den as u64,
    }
}

fn reduce(mut num: i128, mut den: i128) -> (i128, i128) {
    if den < 0 {
        num = -num;
        den = -den;
    }
    let mut a = num.abs();
    let mut b = den;
    while b != 0 {
        let next = a % b;
        a = b;
        b = next;
    }
    if a == 0 {
        return (0, 1);
    }
    (num / a, den / a)
}
