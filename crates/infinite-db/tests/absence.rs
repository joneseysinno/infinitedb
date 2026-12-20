//! The absence vocabulary end to end (D-050-38 to D-050-42): every state is
//! written, survives a reopen, and reads back as itself.

use infinite_db::claim::{BurialReason, PayloadState, WorldValidity};
use infinite_db::{Claim, Database, Kind, NodeId, Presence, ReadView, RevisionId, SpaceId};

fn member(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
}

fn write(db: &Database, claim: Claim) -> RevisionId {
    let session = db.open_session().unwrap();
    let revision = db.assert_claim(&session, claim).unwrap();
    db.commit(&session).unwrap();
    revision
}

fn live(db: &Database, id: u128) -> Presence {
    db.presence_in(NodeId::from_raw(id), ReadView::Live)
}

#[test]
fn headstones_and_exhumation_keep_the_whole_story() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let first = write(&db, member(1).with_payload(vec![7]));
    let buried = write(
        &db,
        member(1).with_burial(BurialReason::RecordedInError, Some(first)),
    );
    assert!(live(&db, 1).is_buried());
    write(
        &db,
        member(1)
            .with_payload(vec![7])
            .with_exhumation(Some(infinite_db::claim::Exhumation {
                restores: first,
                reason: "the source was checked; the error call was wrong".into(),
            })),
    );
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    let presence = live(&db, 1);
    let claim = presence.claim().expect("restored claim is live");
    assert!(presence.is_present());
    assert_eq!(claim.exhumation().unwrap().restores, first);
    let history = db.claims_for(NodeId::from_raw(1));
    assert_eq!(history.len(), 3, "burial and exhumation add, never remove");
    let tombstone = history
        .iter()
        .find(|claim| claim.revision() == buried)
        .unwrap();
    assert_eq!(
        tombstone.burial_reason(),
        Some(&BurialReason::RecordedInError)
    );
    assert_eq!(tombstone.headstone().unwrap().buries, Some(first));
}

#[test]
fn a_tombstone_without_a_headstone_reads_as_unstated() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    write(&db, member(2).with_payload(vec![1]));
    write(&db, member(2).with_tombstone(true));
    let history = db.claims_for(NodeId::from_raw(2));
    let tombstone = history.iter().find(|claim| claim.tombstone()).unwrap();
    assert_eq!(tombstone.burial_reason(), Some(&BurialReason::Unstated));
}

#[test]
fn empty_blank_and_denied_are_distinct_states() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    write(&db, member(3).with_payload_state(PayloadState::Pending));
    write(&db, member(4).with_payload_state(PayloadState::Blank));
    write(&db, member(5).with_denied(true));
    write(&db, member(6));
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert!(live(&db, 3).is_empty());
    let blank = live(&db, 4);
    assert!(blank.is_present());
    assert!(blank.claim().unwrap().is_blank());
    assert!(live(&db, 5).is_denied());
    let zero_bytes = live(&db, 6);
    assert!(zero_bytes.is_present());
    assert_eq!(
        zero_bytes.claim().unwrap().payload_state(),
        PayloadState::Value
    );
    assert!(live(&db, 7).is_silent());
    // Filling a pending value moves the id from empty to present.
    write(&db, member(3).with_payload(vec![42]));
    assert!(live(&db, 3).is_present());
}

#[test]
fn an_ended_claim_keeps_world_time_apart_from_ledger_time() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    write(
        &db,
        member(8)
            .with_payload(vec![1])
            .with_world_validity(Some(WorldValidity {
                from_ms: Some(1_000),
                to_ms: Some(2_000),
            })),
    );
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    let presence = live(&db, 8);
    let claim = presence.claim().unwrap();
    assert!(
        presence.is_present(),
        "ended in the world, still vouched for"
    );
    assert_eq!(claim.ended_at_ms(), Some(2_000));
    assert_eq!(claim.valid_to(), None);
}

#[test]
fn invalid_absence_fields_are_refused_at_write() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    assert!(
        db.assert_claim(
            &session,
            member(9)
                .with_payload(vec![1])
                .with_payload_state(PayloadState::Pending),
        )
        .is_err()
    );
    assert!(
        db.assert_claim(
            &session,
            member(9).with_exhumation(Some(infinite_db::claim::Exhumation {
                restores: RevisionId::legacy(1),
                reason: String::new(),
            })),
        )
        .is_err()
    );
}

#[test]
fn the_facade_buries_and_exhumes() {
    let dir = tempfile::tempdir().unwrap();
    let db = infinite_db::InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let id = NodeId::from_raw(10);
    let first = db
        .assert_claim(&session, member(10).with_payload(vec![1]))
        .unwrap();
    db.commit(&session).unwrap();
    db.bury(
        &session,
        id,
        SpaceId(1),
        Kind::new("member"),
        BurialReason::Withdrawn,
        Some(first),
    )
    .unwrap();
    db.commit(&session).unwrap();
    assert!(db.presence_in(id, ReadView::Live).is_buried());
    db.exhume(
        &session,
        member(10).with_payload(vec![1]),
        first,
        "the author vouches for it again",
    )
    .unwrap();
    db.commit(&session).unwrap();
    let presence = db.presence_in(id, ReadView::Live);
    assert!(presence.is_present());
    assert_eq!(
        presence.claim().unwrap().exhumation().unwrap().restores,
        first
    );
}

#[test]
fn a_capacity_budget_reports_void_and_refuses_when_full() {
    let dir = tempfile::tempdir().unwrap();
    let unbounded = Database::open(dir.path()).unwrap();
    let report = unbounded.space().unwrap();
    assert_eq!(report.allotted, None);
    assert_eq!(report.void(), None);
    drop(unbounded);
    let used = {
        let db = Database::open(dir.path()).unwrap();
        db.space().unwrap().used
    };
    let options = infinite_db::open::OpenOptions {
        capacity_bytes: Some(used + 64 * 1024 * 1024),
        ..Default::default()
    };
    let db = Database::open_with(dir.path(), options).unwrap();
    let report = db.space().unwrap();
    assert!(report.void().unwrap() > 0);
    assert!(report.fill_ratio().unwrap() < 1.0);
    write(&db, member(11).with_payload(vec![1]));
    drop(db);
    let tight = infinite_db::open::OpenOptions {
        capacity_bytes: Some(1),
        ..Default::default()
    };
    let db = Database::open_with(dir.path(), tight).unwrap();
    assert_eq!(db.space().unwrap().void(), Some(0));
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(12).with_payload(vec![1]))
        .unwrap();
    let err = db.commit(&session).unwrap_err();
    assert!(
        matches!(err, infinite_db::EngineError::CapacityFull { .. }),
        "{err}"
    );
    assert!(!err.is_committed());
}

#[test]
fn an_exclusive_scope_refuses_a_held_slot_until_it_is_buried() {
    use infinite_db::catalog::{Allocation, CompactionPolicy, ScopeEntry};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.catalog().publish_scope(
        SpaceId(1),
        ScopeEntry {
            scope_node: NodeId::from_raw(1000),
            compaction: CompactionPolicy::KeepAll,
            allocation: Allocation::Exclusive,
            error_scope: None,
            chart: None,
        },
    );
    let holder = db.open_session().unwrap();
    db.assert_claim(&holder, member(13).with_payload(vec![1]))
        .unwrap();
    db.commit(&holder).unwrap();
    // The holder may revise its own slot.
    db.assert_claim(&holder, member(13).with_payload(vec![2]))
        .unwrap();
    db.commit(&holder).unwrap();
    let other = db.open_session().unwrap();
    let err = db
        .assert_claim(&other, member(13).with_payload(vec![3]))
        .unwrap_err();
    assert!(matches!(err, infinite_db::EngineError::SlotOccupied { .. }));
    db.assert_claim(
        &holder,
        member(13).with_burial(BurialReason::Withdrawn, None),
    )
    .unwrap();
    db.commit(&holder).unwrap();
    db.assert_claim(&other, member(13).with_payload(vec![3]))
        .unwrap();
    db.commit(&other).unwrap();
    assert_eq!(db.claims_for(NodeId::from_raw(13)).len(), 4);
}
