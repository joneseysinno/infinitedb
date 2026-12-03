//! Embedded surface: concurrent sessions, and two writers of one id.

use std::sync::Arc;
use std::thread;

use infinite_db::{Claim, InfiniteDb, Kind, NodeId, ReadView, RevisionId, SpaceId};

fn member(id: u128, byte: u8) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![byte])
}

#[test]
fn two_writers_of_one_id_both_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let first = db.open_session().unwrap();
    let second = db.open_session().unwrap();
    db.assert_claim(&first, member(7, 1)).unwrap();
    db.assert_claim(&second, member(7, 2)).unwrap();
    db.commit(&first).unwrap();
    db.commit(&second).unwrap();
    let history = db.fetch(NodeId::from_raw(7), ReadView::Live);
    assert_eq!(history.len(), 2);
    assert_ne!(history[0].payload(), history[1].payload());
    assert!(history[0].revision() < history[1].revision());
}

#[test]
fn sessions_writing_distinct_ids_all_land() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let mut joins = Vec::new();
    for id in 1u128..=8 {
        let db = Arc::clone(&db);
        joins.push(thread::spawn(move || {
            let session = db.open_session().unwrap();
            db.assert_claim(&session, member(id, id as u8)).unwrap();
            db.commit(&session).unwrap();
        }));
    }
    for join in joins {
        join.join().unwrap();
    }
    for id in 1u128..=8 {
        assert_eq!(db.fetch(NodeId::from_raw(id), ReadView::Live).len(), 1);
    }
}
