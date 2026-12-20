//! Family readings against an independent scan and the core indexes (R9–R14).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, KIND_CHART, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::{InfiniteDb, ReadView, SealedCut};
use infinite_db_reader::admit;
use infinite_db_reader::cap::{Containment, Enclosure, Incidence, Nodes, Regions};
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::chart::ChartView;
use infinite_db_reader::family::graph::{multi_graph, simple_graph};
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::fixture::mix_claims;
use infinite_db_reader::mono::Resolved;
use infinite_db_reader::profile::{self, Profile};
use infinite_db_reader::select::Selector;
use infinite_db_reader::source::CutSource;
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn cut_at(revision: u64) -> SealedCut {
    SealedCut::at_ceiling(RevisionId::legacy(revision))
}

fn link(edge: u128, nodes: &[u128]) -> Claim {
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

fn place(edge: u128, parent: u128, child: u128) -> Claim {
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
}

fn key(bits: &[bool]) -> VectorKey {
    VectorKey::new(vec![Lane::from_bools(bits, true)])
}

fn place_at(edge: u128, parent: u128, child: u128, bits: &[bool]) -> Claim {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key(bits)));
    place(edge, parent, child).with_payload(payload)
}

#[test]
fn graph_drops_wide_edges_and_hypergraph_keeps_them() {
    let claims = vec![link(1, &[1, 2]), link(2, &[1, 2, 3]), link(3, &[4, 5])];
    let cut = cut_at(1);
    let simple = simple_graph(&admit(&claims, &cut), &Profile::graph())
        .into_parts()
        .0;
    let hyper = hyper::read(&claims, &Profile::hypergraph());
    assert_eq!(simple.graph().edges().len(), 2);
    assert_eq!(hyper.graph().edges().len(), 3);
    assert!(
        hyper
            .graph()
            .edges()
            .iter()
            .any(|edge| edge.ends.len() == 3)
    );
}

#[test]
fn parallel_edges_merge_only_in_the_simple_graph() {
    let claims = vec![link(1, &[1, 2]), link(2, &[2, 1])];
    let cut = cut_at(1);
    let simple = simple_graph(&admit(&claims, &cut), &Profile::graph())
        .into_parts()
        .0;
    let multi = multi_graph(&claims, &Profile::multigraph());
    assert_eq!(simple.graph().edges().len(), 1);
    assert_eq!(simple.graph().edges()[0].weight, 2);
    assert_eq!(multi.graph().edges().len(), 2);
}

#[test]
fn an_edge_endpoint_is_a_node_and_a_dangling_end_is_too() {
    let claims = vec![link(10, &[1, 999])];
    let graph = ClaimGraph::from_claims(&claims, &Profile::graph());
    assert!(graph.has_node(id(999)));
    assert!(graph.edge(id(10)).is_some());
    let hyper = hyper::read(&mix_claims(), &Profile::hypergraph());
    assert!(hyper.has_node(id(202)));
}

#[test]
fn incidence_matches_the_core_index() {
    let path = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(path.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claims(&session, vec![link(10, &[1, 2]), link(11, &[2, 3])])
        .unwrap();
    db.commit(&session).unwrap();
    let cut = db.seal(Duration::from_secs(5)).unwrap();
    let claims = CutSource {
        cut: cut.clone(),
        scopes: None,
    }
    .load(&db)
    .unwrap();
    let mut profile = Profile::hypergraph();
    profile.edge = Selector::True;
    profile.binary_only = false;
    let graph = ClaimGraph::from_claims(&claims, &profile);
    let from_core = db
        .incident(id(2), None, None, ReadView::Sealed(&cut))
        .unwrap();
    let core_ids: BTreeSet<NodeId> = from_core.into_iter().map(|(edge, _)| edge).collect();
    let reader_ids: BTreeSet<NodeId> = graph.incident_edges(id(2)).iter().copied().collect();
    assert_eq!(reader_ids, core_ids);
}

#[test]
fn chart_cells_match_the_core_and_a_node_without_a_key_has_none() {
    let path = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(path.path()).unwrap();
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
    let chart = Claim::new(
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
    );
    db.assert_claims(
        &session,
        vec![
            chart,
            place_at(10, 1, 2, &[true, false, true]),
            link(11, &[2, 4]),
        ],
    )
    .unwrap();
    db.commit(&session).unwrap();
    let cut = db.seal(Duration::from_secs(5)).unwrap();
    let claims = CutSource {
        cut: cut.clone(),
        scopes: None,
    }
    .load(&db)
    .unwrap();
    let view = ChartView::from_claims(&claims, &Profile::bigraph());
    let found = view.key_in(id(2), id(1)).expect("placed child");
    assert_eq!(found, key(&[true, false, true]));
    let cells = db
        .chart_cell(id(1), &found, ReadView::Sealed(&cut))
        .unwrap();
    assert!(
        cells.contains(&id(10)),
        "the placing claim is the chart cell hit, got {cells:?}"
    );
    assert!(view.key_in(id(4), id(1)).is_none());
}

#[test]
fn lowest_common_ancestor_matches_an_independent_intersection() {
    let claims = vec![
        place(1, 1, 2),
        place(2, 1, 3),
        place(3, 2, 4),
        place(4, 3, 5),
    ];
    let forest = PlaceForest::from_claims(&admit(&claims, &cut_at(1)), &Profile::place_forest())
        .into_parts()
        .0;
    let mut parents = BTreeMap::new();
    parents.insert(id(2), id(1));
    parents.insert(id(3), id(1));
    parents.insert(id(4), id(2));
    parents.insert(id(5), id(3));
    let ancestors = |node: NodeId| {
        let mut set = BTreeSet::from([node]);
        let mut cursor = node;
        while let Some(parent) = parents.get(&cursor).copied() {
            if !set.insert(parent) {
                break;
            }
            cursor = parent;
        }
        set
    };
    let mut common = ancestors(id(4));
    common = common.intersection(&ancestors(id(5))).copied().collect();
    let independent = common
        .into_iter()
        .max_by_key(|node| ancestors(*node).len() - 1)
        .unwrap();
    assert!(
        matches!(forest.lowest_common(&[id(4), id(5)]), Resolved::Known(Some(found)) if found == independent)
    );
    assert_eq!(independent, id(1));
}

#[test]
fn two_parent_testimony_stays_unresolved_and_a_move_is_one_claim() {
    let claims = vec![place(1, 10, 30), place(2, 20, 30)];
    let forest = PlaceForest::from_claims(&admit(&claims, &cut_at(1)), &Profile::place_forest())
        .into_parts()
        .0;
    assert!(matches!(
        forest.parent_of(id(30)),
        Resolved::Unresolved { .. }
    ));
    let moved = Claim::new(
        id(1),
        RevisionId::legacy(2),
        SpaceId(1),
        Kind::new(KIND_PLACE),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), id(20)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), id(30)).with_polarity(Polarity::Head),
    ]);
    let later = PlaceForest::from_claims(
        &admit(
            &[place(1, 10, 30).at_revision(RevisionId::legacy(1)), moved],
            &cut_at(2),
        ),
        &Profile::place_forest(),
    )
    .into_parts()
    .0;
    assert!(matches!(later.parent_of(id(30)), Resolved::Known(Some(parent)) if parent == id(20)));
}

#[test]
fn boundary_summary_ignores_an_interior_place_edge() {
    let claims = mix_claims();
    let cut = cut_at(1);
    let before = Bigraph::read(&admit(&claims, &cut), &Profile::bigraph())
        .into_parts()
        .0;
    let mut extra = claims.clone();
    extra.push(place(500, 4, 11));
    let after = Bigraph::read(&admit(&extra, &cut), &Profile::bigraph())
        .into_parts()
        .0;
    assert_eq!(
        before.boundary_summary(id(3)),
        after.boundary_summary(id(3))
    );
}

#[test]
fn forgetting_membership_matches_a_direct_bigraph() {
    let claims = mix_claims();
    let cut = cut_at(1);
    let higraph = Higraph::read(&admit(&claims, &cut), &Profile::higraph())
        .into_parts()
        .0;
    let direct = Bigraph::read(&admit(&claims, &cut), &Profile::bigraph())
        .into_parts()
        .0;
    let forgotten = infinite_db_reader::combinator::forget_membership(&higraph);
    assert_eq!(
        forgotten.links().edges().len(),
        direct.links().edges().len()
    );
    assert_eq!(
        forgotten.forest().parent_candidates(id(11)),
        direct.forest().parent_candidates(id(11))
    );
}

#[test]
fn a_stored_profile_roundtrips_and_selects_the_same_edges() {
    let path = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(path.path()).unwrap();
    let session = db.open_session().unwrap();
    let stored = profile::to_claim(&Profile::hypergraph(), id(900), SpaceId(1));
    let mut written = mix_claims();
    written.push(stored);
    db.assert_claims(&session, written).unwrap();
    db.commit(&session).unwrap();
    let cut = db.seal(Duration::from_secs(5)).unwrap();
    let loaded = CutSource {
        cut: cut.clone(),
        scopes: None,
    }
    .load(&db)
    .unwrap();
    let profile_claim = loaded
        .iter()
        .find(|claim| claim.kind().as_str() == "reader_profile")
        .expect("profile claim");
    let pinned =
        infinite_db_reader::claim_graph::from_stored(profile_claim, loaded.claims()).unwrap();
    assert_eq!(
        pinned.profile_pin(),
        Some((profile_claim.id(), profile_claim.revision()))
    );
    let direct = ClaimGraph::from_claims(loaded.claims(), &Profile::hypergraph());
    let keys = |graph: &ClaimGraph| {
        graph
            .edges()
            .into_iter()
            .map(|edge| (edge.id, edge.endpoint_key()))
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(&pinned), keys(&direct));
    assert!(!keys(&pinned).is_empty());
}

#[test]
fn orient_by_role_reads_a_subject_first_containment_claim() {
    let claim = Claim::new(
        id(1),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("contains"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("item"), id(30)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("in"), id(10)).with_polarity(Polarity::Head),
    ]);
    let mut profile = Profile::place_forest().with_orient_by_role(true);
    profile.containment_kind = "contains".into();
    profile.role_polarity.insert("in".into(), Polarity::Tail);
    profile.role_polarity.insert("item".into(), Polarity::Head);
    let forest =
        PlaceForest::from_claims(&admit(std::slice::from_ref(&claim), &cut_at(1)), &profile)
            .into_parts()
            .0;
    assert!(matches!(
        forest.parent_of(id(30)),
        Resolved::Known(Some(parent)) if parent == id(10)
    ));

    let mut stored = profile.clone();
    stored.orient_by_role = false;
    let unoriented = PlaceForest::from_claims(&admit(&[claim], &cut_at(1)), &stored)
        .into_parts()
        .0;
    assert!(matches!(
        unoriented.parent_of(id(10)),
        Resolved::Known(Some(parent)) if parent == id(30)
    ));
}

#[test]
fn two_containment_kinds_and_profile_regions_form_one_higraph() {
    let nest = |edge: u128, kind: &str, container: u128, part: u128| {
        Claim::new(id(edge), RevisionId::legacy(1), SpaceId(1), Kind::new(kind))
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("in"), id(container)).with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("item"), id(part)).with_polarity(Polarity::Head),
            ])
    };
    let member = |edge: u128, kind: &str, blob: u128, node: u128| {
        Claim::new(id(edge), RevisionId::legacy(1), SpaceId(1), Kind::new(kind))
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("blob"), id(blob)).with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("member"), id(node)).with_polarity(Polarity::Head),
            ])
    };
    let claims = vec![
        nest(1, "contains", 10, 20),
        nest(2, "interior", 20, 30),
        member(3, "adopts", 10, 40),
        member(4, "scope", 10, 50),
    ];
    let mut profile = Profile::higraph();
    profile.containment_kind = "contains".into();
    profile = profile
        .with_containment_kinds(vec!["interior".into()])
        .with_membership(vec![("adopts".into(), Some(1)), ("scope".into(), Some(2))]);
    let shape = Higraph::read(&admit(&claims, &cut_at(1)), &profile)
        .into_parts()
        .0;
    assert!(matches!(
        shape.forest().parent_of(id(20)),
        Resolved::Known(Some(parent)) if parent == id(10)
    ));
    assert!(matches!(
        shape.forest().parent_of(id(30)),
        Resolved::Known(Some(parent)) if parent == id(20)
    ));
    assert!(shape.encloses(id(10), id(30)));
    assert!(shape.encloses(id(10), id(40)));
    assert_eq!(shape.regions(), vec![(1, vec![id(40)]), (2, vec![id(50)])]);
    let bigraph = shape.bigraph();
    assert!(bigraph.links().edges().is_empty());
}

#[test]
fn role_polarity_by_kind_orients_the_same_role_on_two_kinds() {
    let scope = Claim::new(id(1), RevisionId::legacy(1), SpaceId(1), Kind::new("scope"))
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("edition"), id(10)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("symbol"), id(50)).with_polarity(Polarity::Head),
        ]);
    let adopts = Claim::new(
        id(2),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("adopts"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("bundle"), id(40)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("edition"), id(10)).with_polarity(Polarity::Head),
    ]);
    let nest = Claim::new(
        id(3),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("contains"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("item"), id(20)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("in"), id(10)).with_polarity(Polarity::Head),
    ]);
    let claims = vec![scope, adopts, nest];
    let mut profile = Profile::higraph()
        .with_orient_by_role(true)
        .with_containment_kinds(vec!["contains".into()])
        .with_membership(vec![("adopts".into(), Some(1)), ("scope".into(), Some(2))])
        .with_role_polarity_by_kind(vec![
            ("contains".into(), "in".into(), Polarity::Tail),
            ("contains".into(), "item".into(), Polarity::Head),
            ("scope".into(), "edition".into(), Polarity::Tail),
            ("scope".into(), "symbol".into(), Polarity::Head),
            ("adopts".into(), "bundle".into(), Polarity::Tail),
            ("adopts".into(), "edition".into(), Polarity::Head),
        ]);
    profile.containment_kind = "contains".into();
    let shape = Higraph::read(&admit(&claims, &cut_at(1)), &profile)
        .into_parts()
        .0;
    assert!(matches!(
        shape.forest().parent_of(id(20)),
        Resolved::Known(Some(parent)) if parent == id(10)
    ));
    assert!(shape.encloses(id(10), id(50)));
    assert!(shape.encloses(id(40), id(10)));
    assert!(shape.encloses(id(40), id(20)));
    assert_eq!(shape.regions(), vec![(1, vec![id(10)]), (2, vec![id(50)])]);
    assert!(shape.enclosure_report().unoriented.is_empty());

    let stored = Profile::decode(&profile.encode()).unwrap();
    let pinned = profile::to_claim(&stored, id(99), SpaceId(1));
    let from_claim = profile::from_claim(&pinned).unwrap();
    let again = Higraph::read(&admit(&claims, &cut_at(1)), &from_claim)
        .into_parts()
        .0;
    assert!(again.encloses(id(10), id(50)));
    assert!(again.encloses(id(40), id(10)));
}

#[test]
fn unknown_roles_stay_unoriented_when_by_kind_maps_are_set() {
    let unknown = Claim::new(id(2), RevisionId::legacy(1), SpaceId(1), Kind::new("scope"))
        .with_endpoints(vec![
            Endpoint::new(Role::new("left"), id(8)),
            Endpoint::new(Role::new("right"), id(9)),
        ]);
    let profile = Profile::higraph()
        .with_membership(vec![("scope".into(), Some(2))])
        .with_role_polarity_by_kind(vec![
            ("scope".into(), "edition".into(), Polarity::Tail),
            ("scope".into(), "symbol".into(), Polarity::Head),
        ]);
    let shape = Higraph::read(&admit(&[unknown], &cut_at(1)), &profile);
    assert!(!shape.value().encloses(id(8), id(9)));
    assert_eq!(shape.value().enclosure_report().unoriented, vec![id(2)]);
}

#[test]
fn higraph_reads_claims_already_admitted_at_the_cut() {
    let claims = vec![place(1, 1, 2)];
    let cut = cut_at(1);
    let admitted = infinite_db_reader::Admitted::from_cut_claims(claims, &cut);
    let shape = Higraph::read(&admitted, &Profile::higraph());
    assert_eq!(shape.cut(), &cut);
    assert!(matches!(
        shape.value().forest().parent_of(id(2)),
        Resolved::Known(Some(parent)) if parent == id(1)
    ));
}

// M1: a 200,000-deep containment chain overflowed the stack in the
// recursive cycle walk. Building it and asking every depth must be cheap.
#[cfg(feature = "place")]
#[test]
fn a_very_deep_place_chain_builds_and_answers_depths() {
    use infinite_db::claim::Endpoint;
    use infinite_db::kind::{Directionality, Polarity, Role};
    use infinite_db_reader::cap::Containment;
    use infinite_db_reader::family::place::PlaceForest;
    use infinite_db_reader::mono::Resolved;
    use infinite_db_reader::profile::Profile;
    let depth: u128 = 200_000;
    let claims: Vec<_> = (0..depth)
        .map(|i| {
            infinite_db::Claim::new(
                infinite_db::NodeId::from_raw(10_000_000 + i),
                infinite_db::RevisionId::legacy(1),
                infinite_db::SpaceId(1),
                infinite_db::Kind::new("place"),
            )
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("container"), infinite_db::NodeId::from_raw(i + 1))
                    .with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("child"), infinite_db::NodeId::from_raw(i))
                    .with_polarity(Polarity::Head),
            ])
        })
        .collect();
    let cut = infinite_db::SealedCut::at_ceiling(infinite_db::RevisionId::legacy(1));
    let forest = PlaceForest::from_claims(
        &infinite_db_reader::admit(&claims, &cut),
        &Profile::place_forest(),
    )
    .into_parts()
    .0;
    assert!(forest.report().cycles.is_empty());
    assert_eq!(
        forest.depth_of(infinite_db::NodeId::from_raw(0)),
        Resolved::Known(depth as usize)
    );
    for i in (0..depth).step_by(997) {
        assert_eq!(
            forest.depth_of(infinite_db::NodeId::from_raw(i)),
            Resolved::Known((depth - i) as usize)
        );
    }
}
