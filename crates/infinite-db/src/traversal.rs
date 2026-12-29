//! Frame-scoped traversal reference (D-050-8).
//!
//! The walk reads incidence: which claims name a node, and at which polarity.
//! That relation is built from the claims given.
//!
//! An edge can have as many ends as there are nodes, and the walk comes to it
//! once from each. So no visit may cost its ends: each side is gone through
//! once (D-050-84).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use crate::claim::Claim;
use crate::ids::{NodeId, RevisionId, SpaceId};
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

struct Edge {
    id: NodeId,
    tails: Vec<NodeId>,
    heads: Vec<NodeId>,
    neutral: Vec<NodeId>,
}

impl Edge {
    fn undirected(&self) -> bool {
        self.tails.is_empty() && self.heads.is_empty()
    }

    fn side(&self, side: Polarity) -> &[NodeId] {
        match side {
            Polarity::Tail => &self.tails,
            Polarity::Head => &self.heads,
            Polarity::Neutral => &self.neutral,
        }
    }
}

/// How a node takes part in an edge.
#[derive(Clone, Copy)]
struct Listed {
    edge: usize,
    tail: bool,
    head: bool,
}

/// What the walk has done with an edge.
#[derive(Clone, Default)]
struct Visited {
    listed: bool,
    /// The side the walk comes from was reported.
    reported: bool,
    /// Ends of that side known to be activated, from the first on. Nodes
    /// stay activated, so this never goes back.
    activated: usize,
    /// Sides whose nodes were queued: tails, heads, neutral.
    queued: [bool; 3],
}

struct Walk {
    result: TraversalResult,
    seen: HashSet<NodeId>,
    activated: HashSet<NodeId>,
    queue: VecDeque<(NodeId, usize)>,
}

impl Walk {
    /// Report the nodes of a side that were not seen yet, without walking on
    /// from them.
    fn report(&mut self, nodes: &[NodeId], level: usize) {
        for &node in nodes {
            if self.seen.insert(node) {
                self.result.nodes.push(TraversalNode {
                    node,
                    level,
                    arrival: TraversalArrival::CoCause,
                });
            }
        }
    }

    fn enqueue(&mut self, nodes: &[NodeId], level: usize) {
        for &node in nodes {
            if self.seen.insert(node) {
                self.result.nodes.push(TraversalNode {
                    node,
                    level,
                    arrival: TraversalArrival::Expanded,
                });
                self.activated.insert(node);
                self.queue.push_back((node, level));
            }
        }
    }
}

/// Walk `claims`. Only the latest non-tombstone revision of each id, inside
/// `spec.edge_space`, is an edge.
///
/// For more than one revision of an edge from a ledger that imports from
/// others, pass [`ClaimOrder::latest`](crate::claim_order::ClaimOrder::latest)
/// of the claims (D-050-93).
pub fn traverse(claims: &[Claim], spec: &TraversalSpec) -> TraversalResult {
    let edges = edges_of(claims, spec);
    let adjacency = adjacency(&edges);
    let mut visited = vec![Visited::default(); edges.len()];
    let start = TraversalNode {
        node: spec.start,
        level: 0,
        arrival: TraversalArrival::Start,
    };
    let mut walk = Walk {
        result: TraversalResult {
            nodes: vec![start],
            edges: Vec::new(),
        },
        seen: HashSet::from([spec.start]),
        activated: HashSet::from([spec.start]),
        queue: VecDeque::from([(spec.start, 0)]),
    };

    while let Some((node, level)) = walk.queue.pop_front() {
        if level >= spec.max_depth {
            continue;
        }
        for &Listed { edge, tail, head } in adjacency.get(&node).into_iter().flatten() {
            let visited = &mut visited[edge];
            let edge = &edges[edge];
            // Which side the walk comes from and where it goes. The node is
            // on the first one, and has been seen, so taking that side whole
            // adds nothing for it.
            let (from, to) = match spec.direction {
                TraversalDirection::Forward if tail => (Some(Polarity::Tail), Polarity::Head),
                TraversalDirection::Backward if head => (Some(Polarity::Head), Polarity::Tail),
                TraversalDirection::Both if edge.undirected() => (None, Polarity::Neutral),
                TraversalDirection::Both if tail => (None, Polarity::Head),
                TraversalDirection::Both => (None, Polarity::Tail),
                _ => continue,
            };
            if !visited.listed {
                visited.listed = true;
                walk.result.edges.push(edge.id);
            }
            if let Some(from) = from {
                let ends = edge.side(from);
                if !visited.reported {
                    visited.reported = true;
                    walk.report(ends, level);
                }
                if spec.mode == TraversalMode::BConnectivity {
                    let waiting = &ends[visited.activated..];
                    visited.activated += waiting
                        .iter()
                        .take_while(|end| walk.activated.contains(end))
                        .count();
                    if visited.activated < ends.len() {
                        continue;
                    }
                }
            }
            if !std::mem::replace(&mut visited.queued[to as usize], true) {
                walk.enqueue(edge.side(to), level + 1);
            }
        }
    }
    walk.result
}

/// The edges that name each node, in edge order.
fn adjacency(edges: &[Edge]) -> HashMap<NodeId, Vec<Listed>> {
    let mut adjacency: HashMap<NodeId, Vec<Listed>> = HashMap::new();
    for (at, edge) in edges.iter().enumerate() {
        for side in [Polarity::Tail, Polarity::Head, Polarity::Neutral] {
            for node in edge.side(side) {
                let listed = adjacency.entry(*node).or_default();
                if listed.last().is_none_or(|last| last.edge != at) {
                    listed.push(Listed {
                        edge: at,
                        tail: false,
                        head: false,
                    });
                }
                let last = listed.last_mut().expect("just pushed");
                last.tail |= side == Polarity::Tail;
                last.head |= side == Polarity::Head;
            }
        }
    }
    adjacency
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
    let follows = |claim: &&Claim| {
        let kinds = spec.follow_kinds.as_ref();
        kinds.is_none_or(|kinds| kinds.contains(claim.kind()))
    };
    latest
        .into_values()
        .filter(follows)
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
    // Take away nodes nothing leads to, and edges whose tails are all gone,
    // until none is left. A cycle keeps its own. An edge counts as a step of
    // its own, so one with many tails and heads costs their sum.
    let edges: Vec<&Edge> = edges.iter().filter(|edge| !edge.undirected()).collect();
    let mut leads_to: HashMap<NodeId, usize> = HashMap::new();
    let mut leaves: HashMap<NodeId, Vec<usize>> = HashMap::new();
    for (at, edge) in edges.iter().enumerate() {
        for tail in &edge.tails {
            leads_to.entry(*tail).or_default();
            leaves.entry(*tail).or_default().push(at);
        }
        // An edge without tails leads nowhere from anywhere.
        for head in edge.heads.iter().filter(|_| !edge.tails.is_empty()) {
            *leads_to.entry(*head).or_default() += 1;
        }
    }
    let mut tails_left: Vec<usize> = edges.iter().map(|edge| edge.tails.len()).collect();
    let free = leads_to.iter().filter(|(_, count)| **count == 0);
    let mut free: Vec<NodeId> = free.map(|(node, _)| *node).collect();
    let mut taken = 0;
    while let Some(node) = free.pop() {
        taken += 1;
        for &at in leaves.get(&node).into_iter().flatten() {
            tails_left[at] -= 1;
            if tails_left[at] > 0 {
                continue;
            }
            for head in &edges[at].heads {
                let count = leads_to.get_mut(head).expect("every head was counted");
                *count -= 1;
                if *count == 0 {
                    free.push(*head);
                }
            }
        }
    }
    taken == leads_to.len()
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

    /// Every visit of one edge used to copy its ends: 28 s at this size.
    #[test]
    fn one_edge_over_every_node_is_walked_in_one_pass() {
        let all: Vec<u128> = (1..=20_000).collect();
        let link = vec![undirected(90_000, &all)];
        let both = |mode| spec(1, TraversalDirection::Both, mode, usize::MAX);
        let walked = traverse(&link, &both(TraversalMode::Reachability));
        assert_eq!((walked.nodes.len(), walked.edges.len()), (20_000, 1));
        // The first node leads to every tail, and the tails to a head.
        let claims = vec![
            edge(90_000, "flow", &[1], &all[1..10_000]),
            edge(90_001, "flow", &all[1..10_000], &all[10_000..]),
        ];
        let mode = TraversalMode::BConnectivity;
        let walked = traverse(&claims, &spec(1, TraversalDirection::Forward, mode, 10));
        assert_eq!(walked.level_of(NodeId::from_raw(20_000)), Some(2));
        assert!(is_acyclic(&claims, SpaceId(1)));
        // A long chain does not run out of stack.
        let mut chain: Vec<Claim> = (1..50_000)
            .map(|n| edge(100_000 + n, "flow", &[n], &[n + 1]))
            .collect();
        assert!(is_acyclic(&chain, SpaceId(1)));
        chain.push(edge(99_999, "flow", &[50_000], &[1]));
        assert!(!is_acyclic(&chain, SpaceId(1)));
    }
}
