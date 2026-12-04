//! Every `docs/READERS_LEDGER.md` row is ported or retired (R23).

use std::collections::BTreeSet;
use std::time::Duration;

use infinite_db::SealedCut;
use infinite_db::InfiniteDb;
use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, KIND_CHART, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::tags::TagSet;
use infinite_db_reader::algo::analytics::{center_periphery, weighted_constellations};
use infinite_db_reader::algo::flow::{
    DirectionBox, flow_edges, flow_vectors, group_by_direction, outside_box, quantize_direction,
};
use infinite_db_reader::cap::Incidence;
use infinite_db_reader::claim_graph::{ClaimGraph, edge_sort_key};
use infinite_db_reader::combinator::contract;
use infinite_db_reader::family::chart::ChartView;
use infinite_db_reader::incremental::IncrementalGraph;
use infinite_db_reader::family::graph::simple_graph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::profile::Profile;
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
use infinite_db_reader::admit;

const PORTED: &[&str] = &[
    "flow_vector_derivation_directed_only",
    "quantized_direction_region_scan",
    "anomaly_forbidden_direction_bbox",
    "bus_idempotency_reopen_rebuilds_flow_index",
    "wave4_no_common_ancestor_no_vector",
    "wave4_cross_space_flow_vector",
    "wave3_register_or_get_racing_id",
    "path_of_five_is_one_constellation",
    "detection_respects_edge_weights",
    "contract_keeps_every_crossing_edge",
    "center_periphery_is_byte_stable",
    "sorted_edges_include_endpoints_in_key",
    "placement_edge_order_is_stable_across_instances",
    "thousand_hyperedges_on_one_endpoint_all_survive",
    "hyperedge_ids_72_and_200_both_survive",
    "coords_72_and_200_have_disjoint_incidence",
    "universe_graph_rebuilds_are_byte_stable",
];

const RETIRED: &[(&str, &str)] = &[
    (
        "wave1_registry_tree_and_catalog",
        "D-SC5 space-tower registry is not a claim reader",
    ),
    (
        "wave3_density_tracks_writes",
        "D-SC5 density is not claim structure",
    ),
    ("wave3_density_durable_after_reopen", "D-SC5"),
    ("wave3_descent_conformance_fixture", "D-SC5"),
    ("wave4_same_space_flow_vector_regression", "D-050-7"),
    (
        "inv_nex_endpoint_exists_blocks_space_removal",
        "D-050-7 nexus is retired",
    ),
    ("inv_nex_append_only_tombstone_as_of", "D-050-7"),
    ("inv_uni_void_ratio_statistics", "D-050-7"),
    ("pin_roundtrip_embedded", "D-050-7"),
    ("inv_epi_append_only_observe_after_projected", "D-050-7"),
    ("inv_uni_projected_placement_edges", "D-050-7"),
    ("nexus_write_visible_in_graph", "D-050-7"),
    ("inv_uni_void_empty_universe", "D-050-7"),
    ("ephemeris_append_and_presence", "D-050-7"),
    ("graze_nexus_ids_distinct_for_transposed_pairs", "D-050-7"),
    ("inv_eph_unclustered_zero_weight_graze", "D-050-7"),
    (
        "transfer_resumes_from_injected_copying_phase",
        "D-B12 the injected copying phase is vacuous",
    ),
    (
        "ephemeris_frame_queries_testimony",
        "D-050-7 frame testimony is not a claim-graph reading",
    ),
];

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

fn weighted(edge: u128, left: u128, right: u128, weight: u64) -> Claim {
    let mut tags = TagSet::new();
    tags.insert(Profile::graph().weight_tag, weight);
    undirected(edge, &[left, right]).with_tags(tags)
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

fn place_key(edge: u128, parent: u128, child: u128, bits: &[bool]) -> Claim {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
    payload.extend(infinite_db_vkey::codec::encode(&VectorKey::new(vec![
        Lane::from_bools(bits, true),
    ])));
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

fn chart(container: u128) -> Claim {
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

fn flows_at(
    claims: &[Claim],
    here: &SealedCut,
) -> Vec<infinite_db_reader::algo::flow::FlowVector> {
    let profile = Profile::digraph();
    flow_vectors(
        &ClaimGraph::from_claims(claims, &profile),
        &PlaceForest::from_claims(&admit(claims, here), &profile)
            .into_parts()
            .0,
        &ChartView::from_claims(claims, &profile),
        here,
    )
    .into_parts()
    .0
}

fn flows(claims: &[Claim]) -> Vec<infinite_db_reader::algo::flow::FlowVector> {
    flows_at(claims, &cut())
}

fn positioned() -> Vec<Claim> {
    vec![
        chart(1),
        place_key(20, 1, 2, &[true, false]),
        place_key(21, 1, 3, &[false, true]),
        arrow(10, 2, 3),
    ]
}

#[test]
fn every_ledger_row_is_ported_or_retired() {
    let doc = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/READERS_LEDGER.md"
    ))
    .unwrap();
    let mut names = Vec::new();
    for line in doc.lines() {
        if !line.starts_with("| ") || line.starts_with("| file") || line.starts_with("|---") {
            continue;
        }
        let mut columns = line
            .split('|')
            .map(str::trim)
            .filter(|column| !column.is_empty());
        let _file = columns.next();
        if let Some(name) = columns.next() {
            names.push(name.to_string());
        }
    }
    assert!(!names.is_empty());
    for name in &names {
        let ported = PORTED.contains(&name.as_str());
        let retired = RETIRED.iter().any(|(row, _)| *row == name);
        assert!(ported ^ retired, "{name} needs a port or a retirement");
        assert!(PORTED.contains(&name.as_str()) || RETIRED.iter().any(|(row, _)| *row == name));
    }
    let source = include_str!("ledger.rs");
    for name in PORTED {
        assert!(source.contains(&format!("fn {name}")), "{name} has no test");
    }
}

#[test]
fn flow_vector_derivation_directed_only() {
    assert_eq!(flows(&positioned()).len(), 1);
    let mut claims = positioned();
    claims.retain(|claim| claim.id() != id(10));
    claims.push(undirected(10, &[2, 3]));
    assert!(flows(&claims).is_empty());
}

#[test]
fn quantized_direction_region_scan() {
    let found = flows(&positioned());
    let groups = group_by_direction(&found);
    assert_eq!(groups[&found[0].quantized], vec![id(10)]);
    assert_eq!(found[0].quantized, quantize_direction(&found[0].delta, 3));
}

#[test]
fn anomaly_forbidden_direction_bbox() {
    let found = flows(&positioned());
    let outside = outside_box(
        &found,
        &DirectionBox {
            min: vec![4_000],
            max: vec![4_001],
        },
    );
    assert_eq!(outside.len(), 1);
    let inside = DirectionBox {
        min: found[0].delta.clone(),
        max: found[0].delta.clone(),
    };
    assert!(outside_box(&found, &inside).is_empty());
}

#[test]
fn bus_idempotency_reopen_rebuilds_flow_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    db.inner()
        .catalog()
        .admit_chart(
            id(1),
            ChartSpec {
                axes: vec![AxisSpec { max_bits: 8 }],
            },
        )
        .unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, chart(1)).unwrap();
    db.commit(&session).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claims(
        &session,
        vec![
            place_key(20, 1, 2, &[true, false]),
            place_key(21, 1, 3, &[false, true]),
            arrow(10, 2, 3),
        ],
    )
    .unwrap();
    db.commit(&session).unwrap();
    let cut = db.seal(Duration::from_secs(5)).unwrap();
    let view = IncrementalGraph::bootstrap(&db, Profile::digraph(), &cut).unwrap();
    let once = flow_edges(&flows_at(&view.claims(), &cut));
    assert!(!once.is_empty(), "the sealed ledger has a flow");
    let cursor = dir.path().join("cursor.bin");
    view.save_cursor(&cursor).unwrap();
    drop(view);
    drop(db);
    let reopened = InfiniteDb::open(dir.path()).unwrap();
    let resumed =
        IncrementalGraph::resume(&reopened, Profile::digraph(), &cursor, &cut).unwrap();
    assert_eq!(resumed.bootstraps(), 0);
    let twice = flow_edges(&flows_at(&resumed.claims(), &cut));
    assert_eq!(once, twice);
}

#[test]
fn wave4_cross_space_flow_vector() {
    let nested = vec![
        chart(1),
        place_key(20, 1, 2, &[true, false]),
        place_key(22, 2, 4, &[true]),
        place_key(21, 1, 3, &[false, true]),
        arrow(10, 4, 3),
    ];
    let nested_flows = flows(&nested);
    assert_eq!(nested_flows.len(), 1);
    assert!(nested_flows[0].lift_tail >= 1);
    assert_ne!(nested_flows[0].delta, vec![0]);
    let coarse = place_key(20, 1, 2, &[true]);
    let fine = place_key(21, 1, 3, &[true, false, false]);
    let mixed = flows(&vec![chart(1), coarse, fine, arrow(10, 2, 3)]);
    assert_eq!(mixed[0].delta, vec![0]);
}

#[test]
fn wave3_register_or_get_racing_id() {
    use infinite_db_reader::TagRegistry;
    let mut left = TagRegistry::with_reader_namespace();
    let mut right = TagRegistry::with_reader_namespace();
    left.register_namespace("app", 0x0600_0000, 0x0600_0100)
        .unwrap();
    right
        .register_namespace("app", 0x0600_0000, 0x0600_0100)
        .unwrap();
    assert_eq!(
        left.register("app", "wall").unwrap(),
        right.register("app", "wall").unwrap()
    );
    assert_ne!(
        left.register("app", "wall").unwrap(),
        left.register("app", "slab").unwrap()
    );
}

#[test]
fn wave4_no_common_ancestor_no_vector() {
    let claims = vec![
        chart(1),
        chart(8),
        place_key(20, 1, 2, &[true]),
        place_key(21, 8, 3, &[false]),
        arrow(10, 2, 3),
    ];
    assert!(flows(&claims).is_empty());
}

#[test]
fn path_of_five_is_one_constellation() {
    let claims: Vec<Claim> = (1..5).map(|n| undirected(n, &[n, n + 1])).collect();
    let graph = simple_graph(&admit(&claims, &cut()), &Profile::graph())
        .into_parts()
        .0;
    let communities = weighted_constellations(graph.graph(), &cut())
        .into_parts()
        .0;
    assert_eq!(communities, vec![vec![id(1), id(2), id(3), id(4), id(5)]]);
}

#[test]
fn detection_respects_edge_weights() {
    let heavy = ClaimGraph::from_claims(
        &[
            weighted(1, 1, 2, 1),
            weighted(2, 2, 3, 1),
            weighted(3, 3, 4, 10),
            weighted(4, 4, 5, 1),
        ],
        &Profile::graph(),
    );
    let communities = weighted_constellations(&heavy, &cut()).into_parts().0;
    let of = |node: NodeId| {
        communities
            .iter()
            .find(|group| group.contains(&node))
            .cloned()
            .unwrap()
    };
    assert!(of(id(3)).contains(&id(4)));
    assert!(!of(id(3)).contains(&id(1)));
}

#[test]
fn contract_keeps_every_crossing_edge() {
    let graph = ClaimGraph::from_claims(
        &[
            weighted(1, 1, 3, 4),
            weighted(2, 2, 4, 1),
            undirected(3, &[1, 2]),
        ],
        &Profile::multigraph(),
    );
    let contracted = contract(&graph, &[vec![id(1), id(2)], vec![id(3), id(4)]], &cut())
        .into_parts()
        .0;
    assert_eq!(contracted.edges().len(), 1);
    assert_eq!(contracted.edges()[0].weight, 5);
}

#[test]
fn center_periphery_is_byte_stable() {
    let claims: Vec<Claim> = (1..5).map(|n| undirected(n, &[n, n + 1])).collect();
    let view = simple_graph(&admit(&claims, &cut()), &Profile::graph())
        .into_parts()
        .0;
    let first = center_periphery(&view, &cut()).into_parts().0;
    let second = center_periphery(&view, &cut()).into_parts().0;
    assert_eq!(format!("{first:?}"), format!("{second:?}"));
    assert_eq!(first[0].center, vec![id(3)]);
    assert_eq!(first[0].periphery, vec![id(1), id(5)]);
}

#[test]
fn sorted_edges_include_endpoints_in_key() {
    let graph = ClaimGraph::from_claims(
        &[undirected(100, &[1, 2]), undirected(1, &[5, 6])],
        &Profile::graph(),
    );
    let keys: Vec<_> = graph.edges().into_iter().map(edge_sort_key).collect();
    assert!(keys[0].0 < keys[1].0);
    assert_eq!(keys[0].1, id(100));
}

#[test]
fn placement_edge_order_is_stable_across_instances() {
    let mut shuffled = vec![
        undirected(3, &[5, 6]),
        undirected(1, &[1, 2]),
        undirected(2, &[2, 3]),
    ];
    let first = ClaimGraph::from_claims(&shuffled, &Profile::hypergraph());
    shuffled.reverse();
    let second = ClaimGraph::from_claims(&shuffled, &Profile::hypergraph());
    assert_eq!(first.edges().len(), second.edges().len());
    for (left, right) in first.edges().into_iter().zip(second.edges()) {
        assert_eq!(left.id, right.id);
        assert_eq!(left.endpoint_key(), right.endpoint_key());
    }
}

#[test]
fn thousand_hyperedges_on_one_endpoint_all_survive() {
    let claims: Vec<Claim> = (1..=1000).map(|n| undirected(n, &[1, n + 1])).collect();
    let graph = hyper::read(&claims, &Profile::hypergraph());
    assert_eq!(graph.graph().edges().len(), 1000);
    assert_eq!(graph.graph().incident_edges(id(1)).len(), 1000);
}

#[test]
fn hyperedge_ids_72_and_200_both_survive() {
    let graph = hyper::read(
        &[undirected(72, &[1, 2, 3]), undirected(200, &[3, 4])],
        &Profile::hypergraph(),
    );
    assert!(graph.graph().edge(id(72)).is_some());
    assert!(graph.graph().edge(id(200)).is_some());
}

#[test]
fn coords_72_and_200_have_disjoint_incidence() {
    let graph = hyper::read(
        &[undirected(1, &[72, 73]), undirected(2, &[200, 201])],
        &Profile::hypergraph(),
    );
    let left: BTreeSet<_> = graph
        .graph()
        .incident_edges(id(72))
        .iter()
        .copied()
        .collect();
    let right: BTreeSet<_> = graph
        .graph()
        .incident_edges(id(200))
        .iter()
        .copied()
        .collect();
    assert!(left.is_disjoint(&right));
}

#[test]
fn universe_graph_rebuilds_are_byte_stable() {
    let claims = vec![
        undirected(2, &[4, 5]),
        undirected(1, &[1, 2]),
        undirected(3, &[2, 4]),
    ];
    let mut reversed = claims.clone();
    reversed.reverse();
    let left = ClaimGraph::from_claims(&claims, &Profile::hypergraph());
    let right = ClaimGraph::from_claims(&reversed, &Profile::hypergraph());
    let dump = |graph: &ClaimGraph| {
        graph
            .edges()
            .into_iter()
            .map(|edge| (edge.id, edge.endpoint_key(), edge.weight))
            .collect::<Vec<_>>()
    };
    assert_eq!(dump(&left), dump(&right));
}
