//! Frame-scoped traversal reference (D-050-8).
//!
//! The walk reads incidence: which claims name a node, and at which polarity.
//! Today that relation is built from the admitted claims. Phase F replaces
//! `incident` with the persisted `NodeId → (claim id, polarity)` index. The
//! walk itself stays this one.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::claim::Claim;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::index::incidence::{IncidenceIndex, IncidenceRow};
use crate::kind::{Kind, Polarity};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TraversalDirection {
    Forward,
    Backward,
    #[default]
    Both,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TraversalMode {
    #[default]
    Reachability,
    /// A head is reached only when every tail has been expanded, not merely reported.
    BConnectivity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraversalArrival {
    Start,
    Expanded,
    CoCause,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraversalSpec {
    pub start: NodeId,
    pub edge_space: SpaceId,
    pub max_depth: usize,
    pub direction: TraversalDirection,
    pub mode: TraversalMode,
    pub follow_kinds: Option<Vec<Kind>>,
    pub as_of: Option<RevisionId>,
}

impl TraversalSpec {
    pub fn new(start: NodeId, edge_space: SpaceId, max_depth: usize) -> Self {
        Self {
            start,
            edge_space,
            max_depth,
            direction: TraversalDirection::Both,
            mode: TraversalMode::Reachability,
            follow_kinds: None,
            as_of: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraversalNode {
    pub node: NodeId,
    pub level: usize,
    pub arrival: TraversalArrival,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TraversalResult {
    pub nodes: Vec<TraversalNode>,
    pub edges: Vec<NodeId>,
}

impl TraversalResult {
    pub fn level_of(&self, node: NodeId) -> Option<usize> {
        self.nodes
            .iter()
            .find(|found| found.node == node)
            .map(|found| found.level)
    }
}

#[derive(Clone)]
struct Edge {
    id: NodeId,
    kind: String,
    tails: Vec<NodeId>,
    heads: Vec<NodeId>,
    neutral: Vec<NodeId>,
}

impl Edge {
    fn undirected(&self) -> bool {
        self.tails.is_empty() && self.heads.is_empty()
    }
}

/// Walk `claims`. Only the latest non-tombstone revision of each id, inside
/// `spec.edge_space`, is an edge.
pub fn traverse(claims: &[Claim], spec: &TraversalSpec) -> TraversalResult {
    let edges = edges_of(claims, spec);
    let adjacency = adjacency_from_incidence(&edges);
    let mut result = TraversalResult::default();
    let mut seen = BTreeSet::new();
    let mut activated = BTreeSet::new();
    let mut queue = VecDeque::new();

    result.nodes.push(TraversalNode {
        node: spec.start,
        level: 0,
        arrival: TraversalArrival::Start,
    });
    seen.insert(spec.start);
    activated.insert(spec.start);
    queue.push_back((spec.start, 0usize));

    while let Some((node, level)) = queue.pop_front() {
        if level >= spec.max_depth {
            continue;
        }
        let Some(listed) = adjacency.get(&node) else {
            continue;
        };
        for &edge_index in listed {
            let edge = &edges[edge_index];
            if !touches(edge, node, spec.direction) {
                continue;
            }
            if !kind_ok(edge, spec) {
                continue;
            }
            if spec.direction == TraversalDirection::Forward && edge.undirected() {
                continue;
            }
            if spec.direction == TraversalDirection::Backward && edge.undirected() {
                continue;
            }
            if !result.edges.contains(&edge.id) {
                result.edges.push(edge.id);
            }
            match spec.direction {
                TraversalDirection::Forward => {
                    report_side(
                        &mut result,
                        &mut seen,
                        &edge.other_tails(node),
                        level,
                        TraversalArrival::CoCause,
                    );
                    if spec.mode == TraversalMode::BConnectivity
                        && !edge.tails.iter().all(|tail| activated.contains(tail))
                    {
                        continue;
                    }
                    enqueue(
                        &mut result,
                        &mut seen,
                        &mut activated,
                        &mut queue,
                        &edge.heads,
                        level + 1,
                    );
                }
                TraversalDirection::Backward => {
                    report_side(
                        &mut result,
                        &mut seen,
                        &edge.other_heads(node),
                        level,
                        TraversalArrival::CoCause,
                    );
                    if spec.mode == TraversalMode::BConnectivity
                        && !edge.heads.iter().all(|head| activated.contains(head))
                    {
                        continue;
                    }
                    enqueue(
                        &mut result,
                        &mut seen,
                        &mut activated,
                        &mut queue,
                        &edge.tails,
                        level + 1,
                    );
                }
                TraversalDirection::Both => {
                    let next = if edge.undirected() {
                        edge.others(node)
                    } else if edge.tails.contains(&node) {
                        edge.heads.clone()
                    } else {
                        edge.tails.clone()
                    };
                    enqueue(
                        &mut result,
                        &mut seen,
                        &mut activated,
                        &mut queue,
                        &next,
                        level + 1,
                    );
                }
            }
        }
    }
    result
}

fn report_side(
    result: &mut TraversalResult,
    seen: &mut BTreeSet<NodeId>,
    nodes: &[NodeId],
    level: usize,
    arrival: TraversalArrival,
) {
    for node in nodes {
        if seen.insert(*node) {
            result.nodes.push(TraversalNode {
                node: *node,
                level,
                arrival,
            });
        }
    }
}

fn enqueue(
    result: &mut TraversalResult,
    seen: &mut BTreeSet<NodeId>,
    activated: &mut BTreeSet<NodeId>,
    queue: &mut VecDeque<(NodeId, usize)>,
    nodes: &[NodeId],
    level: usize,
) {
    for node in nodes {
        if seen.insert(*node) {
            result.nodes.push(TraversalNode {
                node: *node,
                level,
                arrival: TraversalArrival::Expanded,
            });
            activated.insert(*node);
            queue.push_back((*node, level));
        }
    }
}

/// `NodeId → claim` rows for the edges this walk can see. The walk expands
/// only claims the index lists for the current node.
fn adjacency_from_incidence(edges: &[Edge]) -> BTreeMap<NodeId, Vec<usize>> {
    let mut index = IncidenceIndex::default();
    for edge in edges {
        for (node, polarity) in edge.ends() {
            index.record(IncidenceRow {
                node,
                claim: edge.id,
                polarity,
                space: SpaceId(0),
                revision: RevisionId::ZERO,
                session: crate::hlc::SessionId(0),
                kind: crate::kind::Kind::new(""),
            });
        }
    }
    let position: BTreeMap<NodeId, usize> = edges
        .iter()
        .enumerate()
        .map(|(index, edge)| (edge.id, index))
        .collect();
    let mut adjacency: BTreeMap<NodeId, Vec<usize>> = BTreeMap::new();
    for row in index.iter() {
        let Some(&edge_index) = position.get(&row.claim) else {
            continue;
        };
        let bucket = adjacency.entry(row.node).or_default();
        if !bucket.contains(&edge_index) {
            bucket.push(edge_index);
        }
    }
    adjacency
}

fn touches(edge: &Edge, node: NodeId, direction: TraversalDirection) -> bool {
    match direction {
        TraversalDirection::Forward => edge.tails.contains(&node),
        TraversalDirection::Backward => edge.heads.contains(&node),
        TraversalDirection::Both => {
            edge.tails.contains(&node) || edge.heads.contains(&node) || edge.neutral.contains(&node)
        }
    }
}

fn kind_ok(edge: &Edge, spec: &TraversalSpec) -> bool {
    spec.follow_kinds
        .as_ref()
        .is_none_or(|kinds| kinds.iter().any(|kind| kind.as_str() == edge.kind))
}

impl Edge {
    fn other_tails(&self, node: NodeId) -> Vec<NodeId> {
        self.tails
            .iter()
            .copied()
            .filter(|tail| *tail != node)
            .collect()
    }

    fn other_heads(&self, node: NodeId) -> Vec<NodeId> {
        self.heads
            .iter()
            .copied()
            .filter(|head| *head != node)
            .collect()
    }

    fn others(&self, node: NodeId) -> Vec<NodeId> {
        self.neutral
            .iter()
            .copied()
            .filter(|end| *end != node)
            .collect()
    }

    fn ends(&self) -> Vec<(NodeId, Polarity)> {
        let mut ends = Vec::new();
        ends.extend(
            self.tails
                .iter()
                .copied()
                .map(|node| (node, Polarity::Tail)),
        );
        ends.extend(
            self.heads
                .iter()
                .copied()
                .map(|node| (node, Polarity::Head)),
        );
        ends.extend(
            self.neutral
                .iter()
                .copied()
                .map(|node| (node, Polarity::Neutral)),
        );
        ends
    }
}

fn edges_of(claims: &[Claim], spec: &TraversalSpec) -> Vec<Edge> {
    let mut latest: BTreeMap<NodeId, &Claim> = BTreeMap::new();
    for claim in claims {
        if claim.scope() != spec.edge_space || claim.tombstone() {
            continue;
        }
        if spec.as_of.is_some_and(|ceiling| claim.revision() > ceiling) {
            continue;
        }
        latest
            .entry(claim.id())
            .and_modify(|current| {
                if claim.revision() > current.revision() {
                    *current = claim;
                }
            })
            .or_insert(claim);
    }
    latest
        .into_values()
        .map(|claim| {
            let mut tails = Vec::new();
            let mut heads = Vec::new();
            let mut neutral = Vec::new();
            for endpoint in claim.endpoints() {
                match endpoint.polarity() {
                    Polarity::Tail => tails.push(endpoint.node()),
                    Polarity::Head => heads.push(endpoint.node()),
                    Polarity::Neutral => neutral.push(endpoint.node()),
                }
            }
            Edge {
                id: claim.id(),
                kind: claim.kind().as_str().to_string(),
                tails,
                heads,
                neutral,
            }
        })
        .collect()
}

/// Directed tail-to-head graph. A cycle makes this false.
pub fn is_acyclic(claims: &[Claim], space: SpaceId) -> bool {
    let spec = TraversalSpec {
        start: NodeId::from_raw(0),
        edge_space: space,
        max_depth: 0,
        direction: TraversalDirection::Forward,
        mode: TraversalMode::Reachability,
        follow_kinds: None,
        as_of: None,
    };
    let edges = edges_of(claims, &spec);
    let mut graph: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
    for edge in &edges {
        if edge.undirected() {
            continue;
        }
        for tail in &edge.tails {
            graph
                .entry(*tail)
                .or_default()
                .extend(edge.heads.iter().copied());
            graph.entry(*tail).or_default();
            for head in &edge.heads {
                graph.entry(*head).or_default();
            }
        }
    }
    let mut color: BTreeMap<NodeId, u8> = BTreeMap::new();
    fn visit(
        node: NodeId,
        graph: &BTreeMap<NodeId, Vec<NodeId>>,
        color: &mut BTreeMap<NodeId, u8>,
    ) -> bool {
        match color.get(&node).copied() {
            Some(1) => return false,
            Some(2) => return true,
            _ => {}
        }
        color.insert(node, 1);
        for next in graph.get(&node).into_iter().flatten() {
            if !visit(*next, graph, color) {
                return false;
            }
        }
        color.insert(node, 2);
        true
    }
    graph.keys().all(|node| visit(*node, &graph, &mut color))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::Endpoint;
    use crate::kind::{Directionality, Role};

    fn edge(id: u128, kind: &str, tails: &[u128], heads: &[u128]) -> Claim {
        let mut endpoints = Vec::new();
        for tail in tails {
            endpoints.push(
                Endpoint::new(Role::new("n"), NodeId::from_raw(*tail))
                    .with_polarity(Polarity::Tail),
            );
        }
        for head in heads {
            endpoints.push(
                Endpoint::new(Role::new("n"), NodeId::from_raw(*head))
                    .with_polarity(Polarity::Head),
            );
        }
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new(kind),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(endpoints)
    }

    fn undirected(id: u128, nodes: &[u128]) -> Claim {
        let endpoints = nodes
            .iter()
            .map(|node| Endpoint::new(Role::new("n"), NodeId::from_raw(*node)))
            .collect();
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("link"),
        )
        .with_endpoints(endpoints)
    }

    fn spec(
        start: u128,
        direction: TraversalDirection,
        mode: TraversalMode,
        depth: usize,
    ) -> TraversalSpec {
        TraversalSpec {
            start: NodeId::from_raw(start),
            edge_space: SpaceId(1),
            max_depth: depth,
            direction,
            mode,
            follow_kinds: None,
            as_of: None,
        }
    }

    #[test]
    fn forward_and_backward_chains_assign_levels() {
        let claims = vec![edge(10, "flow", &[1], &[2]), edge(11, "flow", &[2], &[3])];
        let forward = traverse(
            &claims,
            &spec(
                1,
                TraversalDirection::Forward,
                TraversalMode::Reachability,
                10,
            ),
        );
        assert_eq!(forward.level_of(NodeId::from_raw(1)), Some(0));
        assert_eq!(forward.level_of(NodeId::from_raw(2)), Some(1));
        assert_eq!(forward.level_of(NodeId::from_raw(3)), Some(2));
        let backward = traverse(
            &claims,
            &spec(
                3,
                TraversalDirection::Backward,
                TraversalMode::Reachability,
                10,
            ),
        );
        assert_eq!(backward.level_of(NodeId::from_raw(3)), Some(0));
        assert_eq!(backward.level_of(NodeId::from_raw(1)), Some(2));
    }

    #[test]
    fn both_mode_walks_an_undirected_chain() {
        let claims = vec![undirected(10, &[1, 2]), undirected(11, &[2, 3])];
        let result = traverse(
            &claims,
            &spec(1, TraversalDirection::Both, TraversalMode::Reachability, 10),
        );
        assert_eq!(result.level_of(NodeId::from_raw(3)), Some(2));
    }

    #[test]
    fn a_co_tail_is_reported_and_not_expanded() {
        let claims = vec![edge(10, "flow", &[1, 2], &[3])];
        let result = traverse(
            &claims,
            &spec(
                1,
                TraversalDirection::Forward,
                TraversalMode::Reachability,
                10,
            ),
        );
        let co = result
            .nodes
            .iter()
            .find(|node| node.node == NodeId::from_raw(2))
            .unwrap();
        assert_eq!(co.arrival, TraversalArrival::CoCause);
        assert_eq!(co.level, 0);
        assert_eq!(result.level_of(NodeId::from_raw(3)), Some(1));
    }

    #[test]
    fn b_connectivity_waits_for_every_tail() {
        let claims = vec![edge(10, "load", &[1, 2], &[3])];
        let reach = traverse(
            &claims,
            &spec(
                1,
                TraversalDirection::Forward,
                TraversalMode::Reachability,
                10,
            ),
        );
        assert_eq!(reach.level_of(NodeId::from_raw(3)), Some(1));
        let conjunctive = traverse(
            &claims,
            &spec(
                1,
                TraversalDirection::Forward,
                TraversalMode::BConnectivity,
                10,
            ),
        );
        assert!(conjunctive.level_of(NodeId::from_raw(3)).is_none());
    }

    #[test]
    fn kind_filter_and_depth_stop_the_walk() {
        let claims = vec![edge(10, "flow", &[1], &[2]), edge(11, "other", &[2], &[3])];
        let mut filtered = spec(
            1,
            TraversalDirection::Forward,
            TraversalMode::Reachability,
            10,
        );
        filtered.follow_kinds = Some(vec![Kind::new("flow")]);
        let result = traverse(&claims, &filtered);
        assert_eq!(result.edges, vec![NodeId::from_raw(10)]);
        assert!(result.level_of(NodeId::from_raw(3)).is_none());
        let claims = vec![
            edge(10, "flow", &[1], &[2]),
            edge(11, "flow", &[2], &[3]),
            edge(12, "flow", &[3], &[4]),
        ];
        let shallow = traverse(
            &claims,
            &spec(
                1,
                TraversalDirection::Forward,
                TraversalMode::Reachability,
                1,
            ),
        );
        assert_eq!(shallow.level_of(NodeId::from_raw(2)), Some(1));
        assert!(shallow.level_of(NodeId::from_raw(3)).is_none());
    }

    #[test]
    fn a_chain_is_acyclic_and_a_loop_is_not() {
        let chain = vec![edge(10, "flow", &[1], &[2]), edge(11, "flow", &[2], &[3])];
        assert!(is_acyclic(&chain, SpaceId(1)));
        let mut cycle = chain;
        cycle.push(edge(12, "flow", &[3], &[1]));
        assert!(!is_acyclic(&cycle, SpaceId(1)));
    }
}
