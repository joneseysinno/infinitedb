//! Appendix A.7 cases 1–6 and 9, on F-CODE (R23).

use std::time::Duration;

use infinite_db::SealedCut;
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db_reader::admit;
use infinite_db_reader::cap::Containment;
use infinite_db_reader::combinator::{forget_membership, project};
use infinite_db_reader::compose::expand_distributive;
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::fixture::{code_shape_claims, code_shape_without_binding};
use infinite_db_reader::pool::DescentPool;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::source::CutSource;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn cut() -> SealedCut {
    SealedCut::at_ceiling(RevisionId::legacy(1))
}

fn view(claims: &[Claim]) -> infinite_db_reader::Sealed<Higraph> {
    Higraph::read(&admit(claims, &cut()), &Profile::higraph())
}

fn member(claim: u128, blob: u128, node: u128) -> Claim {
    Claim::new(
        id(claim),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("member"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("blob"), id(blob)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("part"), id(node)).with_polarity(Polarity::Head),
    ])
}

#[test]
fn case_1_intersection_grows_when_a_member_is_added() {
    let before = view(&code_shape_claims());
    assert_eq!(before.value().intersection(id(8), id(10)), vec![id(9)]);
    let mut claims = code_shape_claims();
    claims.push(member(90, 8, 6));
    let grown = view(&claims);
    assert_eq!(
        grown.value().intersection(id(8), id(10)),
        vec![id(6), id(9)]
    );
}

#[test]
fn case_2_a_distributive_edge_follows_enclosed_members() {
    let sealed = Higraph::read(&admit(&code_shape_claims(), &cut()), &Profile::higraph());
    let (edges, _) = expand_distributive(sealed.value(), id(50), 8, 0, &DescentPool::with_limit(2));
    assert_eq!(edges.len(), 2);
    let mut claims = code_shape_claims();
    claims.push(member(91, 10, 12));
    let grown = Higraph::read(&admit(&claims, &cut()), &Profile::higraph());
    let (edges, next) =
        expand_distributive(grown.value(), id(50), 1, 0, &DescentPool::with_limit(1));
    assert_eq!(edges.len(), 1);
    let rest = expand_distributive(
        grown.value(),
        id(50),
        8,
        next.expect("a second page").index,
        &DescentPool::with_limit(1),
    );
    assert_eq!(edges.len() + rest.0.len(), 3);
}

#[test]
fn case_3_laminar_chapters_and_overlapping_blobs() {
    let shape = view(&code_shape_claims());
    assert!(shape.laminar_zoom(&[id(2), id(3)]).value().is_ok());
    let overlap = shape
        .laminar_zoom(&[id(8), id(10)])
        .value()
        .clone()
        .unwrap_err();
    assert!(overlap.contains(&id(9)));
}

#[test]
fn case_4_zooming_links_ignores_a_new_member() {
    let before = Higraph::read(&admit(&code_shape_claims(), &cut()), &Profile::higraph());
    let zoomed = project(
        &before.map_ref(|shape| shape.forest().clone()),
        &before.map_ref(|shape| shape.bigraph().links().clone()),
        1,
    )
    .unwrap()
    .into_parts()
    .0
    .expect("chapters resolve");
    let mut claims = code_shape_claims();
    claims.push(member(92, 8, 12));
    let after = Higraph::read(&admit(&claims, &cut()), &Profile::higraph());
    let zoomed_after = project(
        &after.map_ref(|shape| shape.forest().clone()),
        &after.map_ref(|shape| shape.bigraph().links().clone()),
        1,
    )
    .unwrap()
    .into_parts()
    .0
    .expect("chapters resolve");
    assert_eq!(zoomed.edges().len(), zoomed_after.edges().len());
}

#[test]
fn case_5_a_topic_can_sit_in_two_regions() {
    let shape = view(&code_shape_claims());
    assert!(
        shape
            .value()
            .region_report()
            .multiply_assigned
            .contains(&id(13))
    );
}

#[test]
fn case_6_a_member_cycle_is_a_report() {
    let path = tempfile::tempdir().unwrap();
    let db = infinite_db::InfiniteDb::open(path.path()).unwrap();
    let first = db.open_session().unwrap();
    db.assert_claim(&first, member(1, 40, 41)).unwrap();
    db.commit(&first).unwrap();
    let second = db.open_session().unwrap();
    db.assert_claim(&second, member(2, 41, 40)).unwrap();
    db.commit(&second).unwrap();
    let sealed = db.seal(Duration::from_secs(5)).unwrap();
    let claims = CutSource {
        cut: sealed.clone(),
        scopes: None,
    }
    .load(&db)
    .unwrap();
    let shape = Higraph::read(&admit(&claims, &sealed), &Profile::higraph())
        .into_parts()
        .0;
    assert!(
        shape
            .enclosure_report()
            .cycles
            .iter()
            .any(|cycle| cycle.contains(&id(40)) && cycle.contains(&id(41)))
    );
    assert!(matches!(
        shape.forest().parent_of(id(40)),
        infinite_db_reader::mono::Resolved::Known(None)
    ));
}

#[test]
fn an_and_decomposition_does_not_flag_orthogonal_regions() {
    let mut claims = code_shape_claims();
    claims.push(
        Claim::new(
            id(70),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("decomposition"),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("blob"), id(14)).with_polarity(Polarity::Tail),
        ])
        .with_payload(b"AND".to_vec()),
    );
    let shape = view(&claims);
    assert!(
        !shape
            .value()
            .region_report()
            .multiply_assigned
            .contains(&id(13)),
        "AND regions are orthogonal"
    );
}

#[test]
fn a_one_ended_port_declaration_is_a_contract_violation() {
    let mut claims = code_shape_claims();
    claims.retain(|claim| claim.id() != id(60) && claim.id() != id(61));
    claims.push(
        Claim::new(id(62), RevisionId::legacy(1), SpaceId(1), Kind::new("port"))
            .with_endpoints(vec![Endpoint::new(Role::new("soil"), id(16))]),
    );
    let bare = Bigraph::read(&admit(&claims, &cut()), &Profile::bigraph())
        .into_parts()
        .0;
    assert!(bare.port_contract().contains(&id(16)));
}

#[test]
fn case_9_unbound_ports_and_unchanged_parents() {
    let bare = Bigraph::read(
        &admit(&code_shape_without_binding(), &cut()),
        &Profile::bigraph(),
    )
    .into_parts()
    .0;
    let bound_h = Higraph::read(&admit(&code_shape_claims(), &cut()), &Profile::higraph())
        .into_parts()
        .0;
    let bound = Bigraph::read(&admit(&code_shape_claims(), &cut()), &Profile::bigraph())
        .into_parts()
        .0;
    assert!(bare.port_contract().contains(&id(16)));
    assert!(!bound.port_contract().contains(&id(16)));
    assert_eq!(
        bare.forest().parent_candidates(id(4)),
        bound.forest().parent_candidates(id(4))
    );
    let forgotten = forget_membership(&bound_h);
    assert_eq!(forgotten.links().edges().len(), bound.links().edges().len());
}
