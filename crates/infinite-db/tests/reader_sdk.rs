//! A reader index over the claim feed. Storage does not call this.

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::reader_sdk::{DEFAULT_BITS_PER_AXIS, flows_at, quantize_direction};
use infinite_db::sealed_cut::SealedCut;
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};

fn edge(id: u128, tail: u128, head: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("flow"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("n"), NodeId::from_raw(tail)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("n"), NodeId::from_raw(head)).with_polarity(Polarity::Head),
    ])
}

#[test]
fn distinct_directions_stay_distinct() {
    let up = quantize_direction(&[0, 10], DEFAULT_BITS_PER_AXIS);
    let down = quantize_direction(&[0, -10], DEFAULT_BITS_PER_AXIS);
    let flat = quantize_direction(&[5, 0], DEFAULT_BITS_PER_AXIS);
    assert_ne!(up, down);
    assert_ne!(up, flat);
    assert_ne!(down, flat);
}

#[test]
fn the_reader_index_matches_a_rebuild_at_a_sealed_cut() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.import_claims(&session, vec![edge(1, 10, 20), edge(2, 20, 5)])
        .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    let high = db
        .export_claims()
        .into_iter()
        .map(|claim| claim.revision())
        .max()
        .unwrap();
    let cut = SealedCut::at_ceiling(high);
    let visible: Vec<_> = db
        .export_claims()
        .into_iter()
        .filter(|claim| cut.admits(claim))
        .collect();
    let before = flows_at(&visible);
    db.drop_indexes().unwrap();
    db.rebuild_indexes().unwrap();
    let visible: Vec<_> = db
        .export_claims()
        .into_iter()
        .filter(|claim| cut.admits(claim))
        .collect();
    assert_eq!(flows_at(&visible), before);
    assert_eq!(before.len(), 2);
}
