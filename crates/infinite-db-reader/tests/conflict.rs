//! F-CONFLICT: two parents and a cyclic enclosure, written for real (R23).

use std::time::Duration;

use infinite_db::SealedCut;
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db_reader::admit;
use infinite_db_reader::cap::Containment;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::fixture::conflict_claims;
use infinite_db_reader::mono::Resolved;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::source::CutSource;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn place(claim: u128, parent: u128, child: u128, revision: u64) -> Claim {
    Claim::new(
        id(claim),
        RevisionId::legacy(revision),
        SpaceId(1),
        Kind::new("place"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), id(parent)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), id(child)).with_polarity(Polarity::Head),
    ])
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
fn both_writes_succeed_and_the_reports_name_them() {
    let path = tempfile::tempdir().unwrap();
    let db = infinite_db::InfiniteDb::open(path.path()).unwrap();
    let first = db.open_session().unwrap();
    db.assert_claim(&first, place(1, 10, 30, 1)).unwrap();
    db.commit(&first).unwrap();
    let second = db.open_session().unwrap();
    db.assert_claim(&second, place(2, 20, 30, 1)).unwrap();
    db.commit(&second).unwrap();
    let third = db.open_session().unwrap();
    db.assert_claims(&third, vec![member(3, 40, 41), member(4, 41, 40)])
        .unwrap();
    db.commit(&third).unwrap();
    let cut = db.seal(Duration::from_secs(5)).unwrap();
    let claims = CutSource {
        cut: cut.clone(),
        scopes: None,
    }
    .load(&db)
    .unwrap();
    assert!(claims.iter().any(|claim| claim.id() == id(1)));
    assert!(claims.iter().any(|claim| claim.id() == id(2)));

    let forest = PlaceForest::from_claims(&admit(&claims, &cut), &Profile::place_forest())
        .into_parts()
        .0;
    assert!(
        forest
            .report()
            .unresolved
            .iter()
            .any(|row| row.node == id(30))
    );
    assert!(matches!(
        forest.parent_of(id(30)),
        Resolved::Unresolved { .. }
    ));
    let higraph = Higraph::read(&admit(&claims, &cut), &Profile::higraph())
        .into_parts()
        .0;
    assert!(
        higraph
            .enclosure_report()
            .cycles
            .iter()
            .any(|cycle| cycle.contains(&id(40)))
    );
    let candidates = forest.parent_candidates(id(30));
    assert!(candidates.contains(&id(10)) && candidates.contains(&id(20)));
    let live = hyper::read(&claims, &Profile::hypergraph());
    assert!(
        live.graph().edges().is_empty(),
        "place and member claims are not links"
    );
    let _ = conflict_claims();
}

#[test]
fn one_revised_place_claim_is_a_move() {
    let early_cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let later_cut = SealedCut::at_ceiling(RevisionId::legacy(2));
    let first = place(1, 10, 30, 1);
    let moved = place(1, 20, 30, 2);
    let early = PlaceForest::from_claims(
        &admit(&[first.clone(), moved.clone()], &early_cut),
        &Profile::place_forest(),
    )
    .into_parts()
    .0;
    assert!(matches!(early.parent_of(id(30)), Resolved::Known(Some(parent)) if parent == id(10)));
    let later = PlaceForest::from_claims(
        &admit(&[first, moved], &later_cut),
        &Profile::place_forest(),
    )
    .into_parts()
    .0;
    assert!(matches!(later.parent_of(id(30)), Resolved::Known(Some(parent)) if parent == id(20)));
    assert!(later.report().unresolved.is_empty());
}
