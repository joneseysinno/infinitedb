//! Traversal, components, analytics, flow, and faces (R17–R20).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::SealedCut;
use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, KIND_CHART, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::tags::TagSet;
use infinite_db::traversal::{TraversalDirection, TraversalMode, TraversalSpec, traverse};
use infinite_db_reader::admit;
use infinite_db_reader::algo::analytics::{center_periphery, constellations, modularity};
use infinite_db_reader::algo::components::{
    cycle_nodes, strong_components, topological, weak_components,
};
use infinite_db_reader::algo::faces::faces;
use infinite_db_reader::algo::flow::{
    DirectionBox, flow_vectors, group_by_direction, outside_box, quantize_axis,
};
use infinite_db_reader::algo::traverse::{bfs, bfs_dir, dfs, dijkstra};
use infinite_db_reader::cap::{Adjacency, Containment, Dir, Incidence, Nodes, Weights};
use infinite_db_reader::claim_graph::{ClaimGraph, End};
use infinite_db_reader::family::chart::ChartView;
use infinite_db_reader::family::graph::simple_graph;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::mono::Resolved;
use infinite_db_reader::profile::Profile;
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn cut() -> SealedCut {
    SealedCut::at_ceiling(RevisionId::legacy(1))
}

fn undirected(edge: u128, nodes: &[u128]) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_endpoints(
        nodes
            .iter()
            .map(|node| Endpoint::new(Role::new("n"), id(*node)))
            .collect(),
    )
}

fn arrow(edge: u128, tail: u128, head: u128) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("tail"), id(tail)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("head"), id(head)).with_polarity(Polarity::Head),
    ])
}

fn digraph(
    claims: &[Claim],
) -> infinite_db_reader::Sealed<infinite_db_reader::family::graph::GraphView> {
    simple_graph(&admit(claims, &cut()), &Profile::digraph())
}

#[test]
fn forward_levels_match_core_traverse() {
    let claims = vec![arrow(10, 1, 2), arrow(11, 2, 3)];
    let view = digraph(&claims);
    let levels = bfs(view.value(), id(1));
    let spec = TraversalSpec {
        start: id(1),
        edge_space: SpaceId(1),
        max_depth: 10,
        direction: TraversalDirection::Forward,
        mode: TraversalMode::Reachability,
        follow_kinds: None,
        as_of: None,
    };
    let core = traverse(&claims, &spec);
    for node in [1u128, 2, 3] {
        assert_eq!(levels.get(&id(node)).copied(), core.level_of(id(node)));
    }
    assert!(infinite_db::traversal::is_acyclic(&claims, SpaceId(1)));
    assert!(cycle_nodes(&view).value().is_empty());
}

#[test]
fn a_cycle_disagrees_with_is_acyclic_and_tarjan_matches_reachability() {
    let claims = vec![arrow(1, 1, 2), arrow(2, 2, 1), arrow(3, 1, 3)];
    let view = digraph(&claims);
    assert!(!infinite_db::traversal::is_acyclic(&claims, SpaceId(1)));
    assert!(!cycle_nodes(&view).value().is_empty());
    let edges = [(id(1), id(2)), (id(2), id(1)), (id(1), id(3))];
    let naive = mutual(&edges);
    let found = strong_components(&view).into_parts().0;
    let mut found_sets: Vec<BTreeSet<NodeId>> = found
        .into_iter()
        .map(|row| row.into_iter().collect())
        .collect();
    found_sets.sort_by_key(|set| set.iter().next().copied());
    assert_eq!(found_sets, naive);
    assert!(topological(&view).value().is_err());
    let chain = digraph(&[arrow(1, 1, 2), arrow(2, 2, 3)]);
    assert!(topological(&chain).value().is_ok());
}

fn mutual(edges: &[(NodeId, NodeId)]) -> Vec<BTreeSet<NodeId>> {
    let nodes: BTreeSet<NodeId> = edges
        .iter()
        .flat_map(|(tail, head)| [*tail, *head])
        .collect();
    let reach = |start: NodeId| {
        let mut seen = BTreeSet::from([start]);
        let mut stack = vec![start];
        while let Some(node) = stack.pop() {
            for (tail, head) in edges {
                if *tail == node && seen.insert(*head) {
                    stack.push(*head);
                }
            }
        }
        seen
    };
    let mut sets: Vec<BTreeSet<NodeId>> = Vec::new();
    for node in nodes {
        let mine: BTreeSet<NodeId> = reach(node)
            .into_iter()
            .filter(|other| reach(*other).contains(&node))
            .collect();
        if !sets.contains(&mine) {
            sets.push(mine);
        }
    }
    sets.sort_by_key(|set| set.iter().next().copied());
    sets
}

#[test]
fn dijkstra_matches_an_independent_bellman_ford() {
    let edges = [(id(1), id(2), 4u64), (id(1), id(3), 10), (id(2), id(3), 1)];
    let claims: Vec<Claim> = edges
        .iter()
        .enumerate()
        .map(|(index, (tail, head, weight))| {
            let mut tags = TagSet::new();
            tags.insert(Profile::digraph().weight_tag, *weight);
            arrow((index + 1) as u128, tail.raw(), head.raw()).with_tags(tags)
        })
        .collect();
    let view = simple_graph(&admit(&claims, &cut()), &Profile::digraph())
        .into_parts()
        .0;
    let fast = dijkstra(&view, id(1));
    let nodes = [id(1), id(2), id(3)];
    let mut slow: BTreeMap<NodeId, u64> = BTreeMap::from([(id(1), 0)]);
    for _ in 0..nodes.len() {
        for (tail, head, weight) in &edges {
            if let Some(so_far) = slow.get(tail).copied() {
                let next = so_far + weight;
                if slow.get(head).is_none_or(|have| next < *have) {
                    slow.insert(*head, next);
                }
            }
        }
    }
    assert_eq!(fast, slow);
    assert_eq!(fast[&id(3)], 5);
    let path = digraph(&[arrow(1, 1, 2), arrow(2, 2, 3)]);
    assert_eq!(dijkstra(path.value(), id(1))[&id(3)], 2);
}

#[test]
fn a_path_of_five_has_one_community_and_its_middle_is_the_center() {
    let claims: Vec<Claim> = (1..5).map(|n| undirected(n, &[n, n + 1])).collect();
    let view = simple_graph(&admit(&claims, &cut()), &Profile::graph());
    let communities = constellations(&view).into_parts().0;
    assert_eq!(communities.len(), 1);
    assert_eq!(communities[0].len(), 5);
    let centers = center_periphery(&view).into_parts().0;
    assert_eq!(centers.len(), 1);
    assert_eq!(centers[0].center, vec![id(3)]);
    assert_eq!(centers[0].periphery, vec![id(1), id(5)]);
    assert_eq!(centers, center_periphery(&view).into_parts().0);
}

#[test]
fn faces_of_a_ternary_edge_are_three_pairs_and_three_points() {
    let graph = ClaimGraph::from_claims(&[undirected(1, &[1, 2, 3])], &Profile::hypergraph());
    assert_eq!(faces(&graph, 2).into_inner().len(), 3);
    assert_eq!(faces(&graph, 1).into_inner().len(), 3);
}

#[test]
fn quantize_matches_the_core_helper_and_flow_is_directed_only() {
    for delta in [0, 1, 10, -10, 100, -3] {
        assert_eq!(
            quantize_axis(i64::from(delta), 3),
            infinite_db::reader_sdk::quantize_axis(delta, 3)
        );
    }
    let claims = positioned(true);
    let flows = flows_of(&claims);
    assert_eq!(flows.len(), 1);
    assert_eq!(
        flows[0].quantized,
        infinite_db_reader::algo::flow::quantize_direction(&flows[0].delta, 3)
    );
    let mut undirected_claims = positioned(true);
    undirected_claims.retain(|claim| claim.id() != id(10));
    undirected_claims.push(undirected(10, &[2, 3]));
    assert!(flows_of(&undirected_claims).is_empty());
    let groups = group_by_direction(&flows);
    assert_eq!(groups.values().map(|ids| ids.len()).sum::<usize>(), 1);
    let forbidden = DirectionBox {
        min: vec![9_000],
        max: vec![9_001],
    };
    assert_eq!(outside_box(&flows, &forbidden).len(), 1);
    assert!(flows_of(&separate_trees()).is_empty());
}

#[test]
fn mixed_precision_lanes_and_cross_level_endpoints_have_deltas() {
    let coarse = key_payload(&[true]);
    let fine = key_payload(&[true, false, false]);
    let same = vec![
        chart_claim(1),
        place_payload(20, 1, 2, coarse.clone()),
        place_payload(21, 1, 3, fine),
        arrow(10, 2, 3),
    ];
    let flows = flows_of(&same);
    assert_eq!(flows.len(), 1);
    assert_eq!(flows[0].delta, vec![0]);
    assert_eq!(flows[0].lift_tail, 0);

    let other = key_payload(&[false, true]);
    let nested = vec![
        chart_claim(1),
        place_payload(20, 1, 2, coarse),
        place_payload(22, 2, 4, Vec::new()),
        place_payload(21, 1, 3, other),
        arrow(10, 4, 3),
    ];
    let flows = flows_of(&nested);
    assert_eq!(flows.len(), 1, "a nested tail lifts to its chart child");
    assert!(flows[0].lift_tail >= 1);
    assert_ne!(flows[0].delta, vec![0]);
}

fn key_payload(bits: &[bool]) -> Vec<u8> {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
    payload.extend(infinite_db_vkey::codec::encode(&VectorKey::new(vec![
        Lane::from_bools(bits, true),
    ])));
    payload
}

fn chart_claim(container: u128) -> Claim {
    Claim::new(
        id(container + 1000),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new(KIND_CHART),
    )
    .with_endpoints(vec![Endpoint::new(Role::new("chart"), id(container))])
    .with_payload(
        ChartSpec {
            axes: vec![AxisSpec { max_bits: 8 }],
        }
        .encode(),
    )
}

fn flows_of(claims: &[Claim]) -> Vec<infinite_db_reader::algo::flow::FlowVector> {
    let profile = Profile::digraph();
    let admitted = admit(claims, &cut());
    flow_vectors(
        &ClaimGraph::from_admitted(&admitted, &profile),
        &PlaceForest::from_claims(&admitted, &profile),
        &ChartView::from_admitted(&admitted, &profile),
    )
    .unwrap()
    .into_parts()
    .0
}

fn positioned(directed: bool) -> Vec<Claim> {
    let _ = directed;
    let mut payload_a = infinite_db::validate::encode_place_lanes(Some(1));
    payload_a.extend(infinite_db_vkey::codec::encode(&VectorKey::new(vec![
        Lane::from_bools(&[true, false], true),
    ])));
    let mut payload_b = infinite_db::validate::encode_place_lanes(Some(1));
    payload_b.extend(infinite_db_vkey::codec::encode(&VectorKey::new(vec![
        Lane::from_bools(&[false, true], true),
    ])));
    vec![
        Claim::new(
            id(9),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new(KIND_CHART),
        )
        .with_endpoints(vec![Endpoint::new(Role::new("chart"), id(1))])
        .with_payload(
            ChartSpec {
                axes: vec![AxisSpec { max_bits: 8 }],
            }
            .encode(),
        ),
        place_payload(20, 1, 2, payload_a),
        place_payload(21, 1, 3, payload_b),
        arrow(10, 2, 3),
    ]
}

fn separate_trees() -> Vec<Claim> {
    let mut claims = positioned(true);
    claims.retain(|claim| claim.id() != id(21) && claim.id() != id(10));
    claims.push(place_payload(
        21,
        8,
        3,
        infinite_db::validate::encode_place_lanes(Some(1)),
    ));
    claims.push(arrow(10, 2, 3));
    claims
}

fn place_payload(edge: u128, parent: u128, child: u128, payload: Vec<u8>) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new(KIND_PLACE),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), id(parent)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), id(child)).with_polarity(Polarity::Head),
    ])
    .with_payload(payload)
}

// M1: these walks recursed once per hop and overflowed the stack on long
// chains. A 100,000-hop chain must now finish with the expected answers.
#[test]
fn deep_chains_do_not_overflow_the_stack() {
    let hops = 100_000u128;
    let mut claims: Vec<Claim> = (0..hops).map(|i| arrow(1_000_000 + i, i, i + 1)).collect();
    let view = digraph(&claims);
    assert_eq!(dfs(view.value(), id(0)).len(), hops as usize + 1);
    assert_eq!(
        strong_components(&view).value().len(),
        hops as usize + 1,
        "a chain is all singleton components"
    );
    assert_eq!(weak_components(&view).value().len(), 1);
    // Close the chain into one big cycle.
    claims.push(arrow(9_000_000, hops, 0));
    let ring = digraph(&claims);
    let strong = strong_components(&ring).into_parts().0;
    assert_eq!(strong.len(), 1);
    assert_eq!(strong[0].len(), hops as usize + 1);
}

/// A graph that does not say its adjacency goes by ends, so every algorithm
/// asks it for neighbours node by node.
struct NodeByNode(ClaimGraph);

impl Nodes for NodeByNode {
    fn nodes(&self) -> Vec<NodeId> {
        self.0.nodes()
    }
    fn has_node(&self, id: NodeId) -> bool {
        self.0.has_node(id)
    }
}

impl Incidence for NodeByNode {
    fn incident_edges(&self, node: NodeId) -> &[NodeId] {
        self.0.incident_edges(node)
    }
    fn endpoints_of(&self, edge: NodeId) -> &[End] {
        self.0.endpoints_of(edge)
    }
}

impl Weights for NodeByNode {
    fn weight_of(&self, edge: NodeId) -> u64 {
        self.0.weight_of(edge)
    }
}

impl Adjacency for NodeByNode {}

/// Links of 2 to 25 ends with mixed polarities. Some name other links.
fn mixed_links(seed: u64) -> Vec<Claim> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut below = move |limit: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % limit
    };
    let nodes = 2 + below(40);
    let links = below(20);
    let mut claims = Vec::new();
    for link in 0..links {
        let arity = if below(3) == 0 { 3 + below(23) } else { 2 };
        let ends = (0..arity).map(|_| {
            let node = match below(12) {
                0 => 1000 + below(links),
                _ => 1 + below(nodes),
            };
            let polarity = match below(3) {
                0 => Polarity::Tail,
                1 => Polarity::Head,
                _ => Polarity::Neutral,
            };
            Endpoint::new(Role::new("n"), id(u128::from(node))).with_polarity(polarity)
        });
        let ends = ends.collect();
        let mut tags = TagSet::new();
        tags.insert(Profile::graph().weight_tag, below(4));
        claims.push(
            undirected(1000 + u128::from(link), &[])
                .with_endpoints(ends)
                .with_tags(tags),
        );
    }
    claims
}

#[test]
fn reading_each_edge_once_answers_as_reading_it_from_every_end() {
    for seed in 1..400 {
        let admitted = admit(&mixed_links(seed), &cut());
        let once = ClaimGraph::from_admitted(&admitted, &Profile::hypergraph());
        let every = once.map_ref(|graph| NodeByNode(graph.clone()));
        let (a, b) = (once.value(), every.value());
        assert_eq!(strong_components(&once), strong_components(&every));
        assert_eq!(topological(&once), topological(&every), "seed {seed}");
        assert_eq!(center_periphery(&once), center_periphery(&every));
        let groups = constellations(&once);
        assert_eq!(groups, constellations(&every), "seed {seed}");
        assert_eq!(modularity(a, groups.value()), modularity(b, groups.value()));
        for start in [1, 2, 1000, 77_777].map(id) {
            for dir in [Dir::Out, Dir::In, Dir::Both] {
                assert_eq!(bfs_dir(a, start, dir), bfs_dir(b, start, dir));
            }
            assert_eq!(dfs(a, start), dfs(b, start), "seed {seed}");
            assert_eq!(dijkstra(a, start), dijkstra(b, start), "seed {seed}");
        }
    }
}

/// At the square of its size, this would not end.
#[test]
fn one_edge_over_every_node_is_read_once() {
    let count = 200_000;
    let nodes: Vec<u128> = (1..=count).collect();
    let admitted = admit(&[undirected(1 << 40, &nodes)], &cut());
    let graph = ClaimGraph::from_admitted(&admitted, &Profile::hypergraph());
    let all: Vec<NodeId> = nodes.iter().copied().map(id).collect();
    assert_eq!(bfs(graph.value(), id(5)).len(), all.len());
    assert_eq!(dijkstra(graph.value(), id(5)).len(), all.len());
    assert_eq!(dfs(graph.value(), id(1)), all);
    assert_eq!(strong_components(&graph).value(), &vec![all.clone()]);
    assert_eq!(constellations(&graph).value(), &vec![all.clone()]);
    assert_eq!(center_periphery(&graph).value()[0].center, all);
}

#[test]
fn a_node_without_links_keeps_its_own_community() {
    let claims = [undirected(10, &[1, 2])];
    let graph = ClaimGraph::from_admitted(&admit(&claims, &cut()), &Profile::hypergraph());
    let alone = graph.map_ref(|graph| {
        let edges = graph.edges().into_iter().cloned();
        let edges = edges.map(|edge| (edge.id, edge)).collect();
        ClaimGraph::from_parts("alone", [1, 2, 3].map(id).into(), edges)
    });
    assert_eq!(
        constellations(&alone).value(),
        &vec![vec![id(1), id(2)], vec![id(3)]]
    );
}

/// Parents, depths and meeting points of a deep, forked tree against walking up.
#[test]
fn places_meet_where_their_chains_do() {
    let parent = |node: u128| match node {
        1 => None,
        // A long chain with a fork every seven places.
        node if node % 7 == 0 => Some(node / 2),
        node => Some(node - 1),
    };
    let count = 700;
    let mut claims: Vec<Claim> = (2..=count)
        .map(|node| {
            let up = parent(node).expect("not the root");
            place_payload(10_000 + node, up, node, Vec::new())
        })
        .collect();
    claims.push(place_payload(20_000, 5_000, 5_001, Vec::new()));
    let forest = PlaceForest::from_claims(&admit(&claims, &cut()), &Profile::place_forest());
    let forest = forest.value();
    let chain = |node: u128| -> Vec<u128> {
        std::iter::successors(Some(node), |node| parent(*node)).collect()
    };
    for left in (1..=count).step_by(13) {
        assert_eq!(
            forest.depth_of(id(left)),
            Resolved::Known(chain(left).len() - 1)
        );
        assert_eq!(
            forest.parent_of(id(left)),
            Resolved::Known(parent(left).map(id))
        );
        for right in (1..=count).step_by(17) {
            let above = chain(right);
            let meet = chain(left).into_iter().find(|node| above.contains(node));
            assert_eq!(
                forest.lowest_common(&[id(left), id(right)]),
                Resolved::Known(meet.map(id))
            );
        }
        assert_eq!(
            forest.lowest_common(&[id(left), id(5_001)]),
            Resolved::Known(None)
        );
    }
}
