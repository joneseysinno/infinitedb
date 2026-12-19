//! Place forest (R12).
//!
//! Containment is testimony. Two parents are a report, not a repair (D-R8).
//! `parent_of` is the place relation. This module does not define enclosure.

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;
use infinite_db::kind::Polarity;

use crate::cap::{Containment, Incidence};
use crate::claim_graph::{ClaimGraph, endpoint_polarity};
use crate::mono::{Resolved, Sealed};
use crate::profile::Profile;
use crate::source::Admitted;

/// A node with more than one parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnresolvedNode {
    /// The child.
    pub node: NodeId,
    /// Parent candidates, sorted.
    pub candidates: Vec<NodeId>,
}

/// What a sealed reading of the forest found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PlaceReport {
    /// Nodes with no parent.
    pub roots: Vec<NodeId>,
    /// Nodes with two or more parents.
    pub unresolved: Vec<UnresolvedNode>,
    /// Directed cycles, each a sorted node list.
    pub cycles: Vec<Vec<NodeId>>,
}

/// The place lens over one cut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaceForest {
    parents: BTreeMap<NodeId, Vec<NodeId>>,
    children: BTreeMap<NodeId, Vec<NodeId>>,
    nodes: BTreeSet<NodeId>,
    report: PlaceReport,
    cycle_nodes: BTreeSet<NodeId>,
    links: ClaimGraph,
    place_claims: Vec<Claim>,
    /// Child, container, raw place payload. Decoded by the chart feature.
    placed: BTreeMap<NodeId, Vec<(NodeId, Vec<u8>)>>,
}

impl PlaceForest {
    /// Resolve containment edges at the cut that admitted `claims`.
    pub fn from_claims(admitted: &Admitted, profile: &Profile) -> Sealed<Self> {
        Sealed::new(Self::resolve(admitted.claims(), profile), admitted.cut())
    }

    /// Place claims that built this forest, including conflicts.
    pub fn place_claims(&self) -> &[Claim] {
        &self.place_claims
    }

    /// The sealed report.
    pub fn report(&self) -> &PlaceReport {
        &self.report
    }

    /// Every parent testimony, including conflicts.
    pub fn parent_candidates(&self, node: NodeId) -> Vec<NodeId> {
        self.parents.get(&node).cloned().unwrap_or_default()
    }

    /// Link graph captured with the forest, used for homes.
    pub fn links(&self) -> &ClaimGraph {
        &self.links
    }

    /// Nodes of the forest.
    pub fn node_ids(&self) -> Vec<NodeId> {
        self.nodes.iter().copied().collect()
    }

    fn resolve(claims: &[Claim], profile: &Profile) -> Self {
        let mut parents: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
        let mut nodes = BTreeSet::new();
        let mut placed: BTreeMap<NodeId, Vec<(NodeId, Vec<u8>)>> = BTreeMap::new();
        let mut place_claims = Vec::new();
        for claim in crate::claim_graph::kind_claims_in(claims, &profile.containment_kind_list()) {
            let Some(container) = endpoint(&claim, Polarity::Tail, profile) else {
                continue;
            };
            let Some(child) = endpoint(&claim, Polarity::Head, profile) else {
                continue;
            };
            place_claims.push(claim.clone());
            nodes.insert(container);
            nodes.insert(child);
            parents.entry(child).or_default().insert(container);
            if claim.payload().len() > 1 {
                placed
                    .entry(child)
                    .or_default()
                    .push((container, claim.payload().to_vec()));
            }
        }
        let parents: BTreeMap<NodeId, Vec<NodeId>> = parents
            .into_iter()
            .map(|(child, set)| (child, set.into_iter().collect()))
            .collect();
        let mut children: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
        for (child, list) in &parents {
            for parent in list {
                children.entry(*parent).or_default().push(*child);
                nodes.insert(*parent);
            }
        }
        for list in children.values_mut() {
            list.sort();
            list.dedup();
        }
        let cycles = find_cycles(&parents, &nodes);
        let cycle_nodes: BTreeSet<NodeId> = cycles.iter().flatten().copied().collect();
        let mut unresolved = Vec::new();
        for (node, list) in &parents {
            if list.len() > 1 {
                unresolved.push(UnresolvedNode {
                    node: *node,
                    candidates: list.clone(),
                });
            }
        }
        unresolved.sort_by_key(|row| row.node);
        let mut roots: Vec<NodeId> = nodes
            .iter()
            .copied()
            .filter(|node| {
                parents
                    .get(node)
                    .map(|list| list.is_empty())
                    .unwrap_or(true)
            })
            .collect();
        roots.sort();
        let report = PlaceReport {
            roots,
            unresolved,
            cycles,
        };
        Self {
            parents,
            children,
            nodes,
            report,
            cycle_nodes,
            links: ClaimGraph::from_claims(claims, profile),
            place_claims,
            placed,
        }
    }

    fn chain(&self, node: NodeId) -> Resolved<Vec<NodeId>> {
        if self.cycle_nodes.contains(&node) {
            return Resolved::Cycle {
                nodes: self.cycle_nodes.iter().copied().collect(),
            };
        }
        if let Some(candidates) = self.parents.get(&node) {
            if candidates.len() > 1 {
                return Resolved::Unresolved {
                    node,
                    candidates: candidates.clone(),
                };
            }
        }
        let mut chain = Vec::new();
        let mut cursor = node;
        let mut guard = 0;
        while let Some(list) = self.parents.get(&cursor) {
            if list.len() > 1 {
                return Resolved::Unresolved {
                    node: cursor,
                    candidates: list.clone(),
                };
            }
            if list.is_empty() {
                break;
            }
            let parent = list[0];
            if self.cycle_nodes.contains(&parent) {
                return Resolved::Cycle {
                    nodes: self.cycle_nodes.iter().copied().collect(),
                };
            }
            chain.push(parent);
            cursor = parent;
            guard += 1;
            if guard > self.nodes.len() + 1 {
                return Resolved::Cycle {
                    nodes: chain.clone(),
                };
            }
        }
        Resolved::Known(chain)
    }
}

impl Containment for PlaceForest {
    fn parent_of(&self, node: NodeId) -> Resolved<Option<NodeId>> {
        match self.chain(node) {
            Resolved::Known(chain) => Resolved::Known(chain.first().copied()),
            Resolved::Unresolved { node, candidates } => Resolved::Unresolved { node, candidates },
            Resolved::Cycle { nodes } => Resolved::Cycle { nodes },
        }
    }

    fn children_of(&self, node: NodeId) -> Vec<NodeId> {
        self.children.get(&node).cloned().unwrap_or_default()
    }

    fn ancestors_of(&self, node: NodeId) -> Resolved<Vec<NodeId>> {
        self.chain(node)
    }

    fn depth_of(&self, node: NodeId) -> Resolved<usize> {
        match self.chain(node) {
            Resolved::Known(chain) => Resolved::Known(chain.len()),
            Resolved::Unresolved { node, candidates } => Resolved::Unresolved { node, candidates },
            Resolved::Cycle { nodes } => Resolved::Cycle { nodes },
        }
    }

    fn lowest_common(&self, nodes: &[NodeId]) -> Resolved<Option<NodeId>> {
        if nodes.is_empty() {
            return Resolved::Known(None);
        }
        let mut sets = Vec::new();
        for node in nodes {
            match self.chain(*node) {
                Resolved::Known(chain) => {
                    let mut set: BTreeSet<NodeId> = chain.into_iter().collect();
                    set.insert(*node);
                    sets.push(set);
                }
                Resolved::Unresolved { node, candidates } => {
                    return Resolved::Unresolved { node, candidates };
                }
                Resolved::Cycle { nodes } => return Resolved::Cycle { nodes },
            }
        }
        let mut common = sets[0].clone();
        for set in &sets[1..] {
            common = common.intersection(set).copied().collect();
        }
        let best = common
            .into_iter()
            .max_by_key(|node| match self.depth_of(*node) {
                Resolved::Known(depth) => depth,
                _ => 0,
            });
        Resolved::Known(best)
    }

    fn home_of(&self, edge: NodeId) -> Resolved<Option<NodeId>> {
        let ends = self.links.endpoints_of(edge);
        if ends.is_empty() {
            return Resolved::Known(None);
        }
        let nodes: Vec<NodeId> = ends.iter().map(|end| end.node).collect();
        self.lowest_common(&nodes)
    }
}

fn endpoint(claim: &Claim, polarity: Polarity, profile: &Profile) -> Option<NodeId> {
    claim
        .endpoints()
        .iter()
        .find(|end| endpoint_polarity(claim.kind().as_str(), end, profile) == polarity)
        .map(|end| end.node())
}

fn find_cycles(
    parents: &BTreeMap<NodeId, Vec<NodeId>>,
    nodes: &BTreeSet<NodeId>,
) -> Vec<Vec<NodeId>> {
    let mut color: BTreeMap<NodeId, u8> = BTreeMap::new();
    let mut stack = Vec::new();
    let mut found = Vec::new();
    let mut ordered: Vec<NodeId> = nodes.iter().copied().collect();
    ordered.sort();
    for node in ordered {
        walk(node, parents, &mut color, &mut stack, &mut found);
    }
    found.sort();
    found.dedup();
    found
}

fn walk(
    node: NodeId,
    parents: &BTreeMap<NodeId, Vec<NodeId>>,
    color: &mut BTreeMap<NodeId, u8>,
    stack: &mut Vec<NodeId>,
    found: &mut Vec<Vec<NodeId>>,
) {
    match color.get(&node).copied() {
        Some(1) => {
            if let Some(at) = stack.iter().position(|stacked| *stacked == node) {
                let mut cycle = stack[at..].to_vec();
                cycle.sort();
                cycle.dedup();
                found.push(cycle);
            }
            return;
        }
        Some(2) => return,
        _ => {}
    }
    color.insert(node, 1);
    stack.push(node);
    if let Some(list) = parents.get(&node) {
        for parent in list {
            walk(*parent, parents, color, stack, found);
        }
    }
    stack.pop();
    color.insert(node, 2);
}

#[cfg(feature = "chart")]
impl crate::cap::Positions for PlaceForest {
    fn position(&self, node: NodeId) -> Option<crate::cap::Position> {
        let (container, payload) = self.placed.get(&node)?.first()?;
        let key = crate::family::chart::decode_place_key(payload)?;
        Some(crate::cap::Position {
            container: *container,
            key,
        })
    }

    fn cell(&self, container: NodeId, key: &infinite_db_vkey::VectorKey) -> Vec<NodeId> {
        let wanted = infinite_db_vkey::codec::encode(key);
        let mut nodes = Vec::new();
        for (node, rows) in &self.placed {
            if rows.iter().any(|(at, payload)| {
                *at == container
                    && crate::family::chart::decode_place_key(payload)
                        .is_some_and(|decoded| infinite_db_vkey::codec::encode(&decoded) == wanted)
            }) {
                nodes.push(*node);
            }
        }
        nodes.sort();
        nodes
    }

    fn boxed(&self, container: NodeId, region: &infinite_db_vkey::BoxQuery) -> Vec<NodeId> {
        let mut nodes = Vec::new();
        for (node, rows) in &self.placed {
            if rows.iter().any(|(at, payload)| {
                *at == container
                    && crate::family::chart::decode_place_key(payload).is_some_and(|decoded| {
                        infinite_db_vkey::scalar::intersects_box(&decoded, region)
                    })
            }) {
                nodes.push(*node);
            }
        }
        nodes.sort();
        nodes
    }
}
