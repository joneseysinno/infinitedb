//! F-2 through F-10: atomic publish, latest reads, tags, discard, history, as-of.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Polarity, Role};
use infinite_db::write_queue::shard_index;
use infinite_db::{
    Claim, Database, InfiniteDb, Kind, NodeId, ReadView, RevisionId, SpaceId, TagId, TagSet,
};

fn member(id: u128, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(payload)
}

fn commit(db: &Database, session: &infinite_db::WriteSession) {
    let durable = db.sync_session_wal(session).unwrap();
    db.commit_session_intent(session, &durable).unwrap();
}

fn two_shard_ids() -> (u128, u128) {
    let mut first = None;
    for id in 1..10_000u128 {
        let shard = shard_index(NodeId::from_raw(id), 8);
        match first {
            None => first = Some((id, shard)),
            Some((kept, kept_shard)) if shard != kept_shard => return (kept, id),
            _ => {}
        }
    }
    panic!("could not find two ids on different shards");
}

#[test]
fn a_failed_shard_hold_is_invisible_until_reopen_replays_the_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    let (left, right) = two_shard_ids();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(left, vec![1])).unwrap();
    db.assert_claim(&session, member(right, vec![2])).unwrap();
    db.testing_fail_next_shard_hold();
    let durable = db.sync_session_wal(&session).unwrap();
    let reader = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for _ in 0..50 {
                assert!(db.claims_for(NodeId::from_raw(left)).is_empty());
                assert!(db.claims_for(NodeId::from_raw(right)).is_empty());
                thread::sleep(Duration::from_millis(1));
            }
        })
    };
    assert!(db.commit_session_intent(&session, &durable).is_err());
    reader.join().unwrap();
    assert!(db.claims_for(NodeId::from_raw(left)).is_empty());
    assert!(db.claims_for(NodeId::from_raw(right)).is_empty());
    drop(session);
    drop(db);
    let reopened = Database::open(dir.path()).unwrap();
    assert_eq!(reopened.claims_for(NodeId::from_raw(left)).len(), 1);
    assert_eq!(reopened.claims_for(NodeId::from_raw(right)).len(), 1);
}

#[test]
fn live_incident_sees_every_returned_link_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, vec![1])).unwrap();
    db.assert_claim(&session, member(2, vec![2])).unwrap();
    db.commit(&session).unwrap();
    for n in 0..200u128 {
        let edge = Claim::new(
            NodeId::from_raw(1_000 + n),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("link"),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("from"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("to"), NodeId::from_raw(2)).with_polarity(Polarity::Head),
        ]);
        db.assert_claim(&session, edge).unwrap();
        db.commit(&session).unwrap();
        let hits = db
            .incident(NodeId::from_raw(1), Some(Polarity::Tail), ReadView::Live)
            .unwrap();
        assert_eq!(hits.len(), (n + 1) as usize, "commit {n} was not visible");
    }
}

#[test]
fn fetch_latest_and_revision_count_match_full_history() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(7, vec![1])).unwrap();
    db.commit(&session).unwrap();
    db.assert_claim(&session, member(7, vec![2])).unwrap();
    db.commit(&session).unwrap();
    let latest = db
        .fetch_latest(NodeId::from_raw(7), ReadView::Live)
        .unwrap();
    assert_eq!(latest.payload(), &[2]);
    assert_eq!(
        db.revision_count(NodeId::from_raw(7), ReadView::Live, true),
        2
    );
    let history = db.fetch(NodeId::from_raw(7), ReadView::Live);
    assert_eq!(history.len(), 2);
    assert_eq!(history.last().unwrap().payload(), latest.payload());
}

#[test]
fn delete_does_not_resurrect_old_revisions_in_query() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(3, vec![1])).unwrap();
    commit(&db, &session);
    db.assert_claim(&session, member(3, vec![2])).unwrap();
    commit(&db, &session);
    db.assert_claim(&session, member(3, vec![]).with_tombstone(true))
        .unwrap();
    commit(&db, &session);
    assert!(db.query(SpaceId(1)).is_empty());
    assert!(db.live_ids(SpaceId(1), None, ReadView::Live).is_empty());
    assert_eq!(db.query_revisions(SpaceId(1)).len(), 2);
}

#[test]
fn find_by_tag_follows_updates_and_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let mut tags = TagSet::new();
    tags.insert(TagId(16), 9);
    db.assert_claim(&session, member(4, vec![1]).with_tags(tags.clone()))
        .unwrap();
    db.commit(&session).unwrap();
    assert_eq!(
        db.find_by_tag(SpaceId(1), None, TagId(16), 9, ReadView::Live),
        vec![NodeId::from_raw(4)]
    );
    let mut next = TagSet::new();
    next.insert(TagId(16), 8);
    db.assert_claim(&session, member(4, vec![2]).with_tags(next))
        .unwrap();
    db.commit(&session).unwrap();
    assert!(
        db.find_by_tag(SpaceId(1), None, TagId(16), 9, ReadView::Live)
            .is_empty()
    );
    assert_eq!(
        db.find_by_tag(SpaceId(1), None, TagId(16), 8, ReadView::Live),
        vec![NodeId::from_raw(4)]
    );
    db.tombstone(
        &session,
        NodeId::from_raw(4),
        SpaceId(1),
        Kind::new("member"),
    )
    .unwrap();
    db.commit(&session).unwrap();
    assert!(
        db.find_by_tag(SpaceId(1), None, TagId(16), 8, ReadView::Live)
            .is_empty()
    );
}

#[test]
fn discard_drops_pending_claims_and_keeps_the_session() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(5, vec![1])).unwrap();
    session.discard().unwrap();
    assert!(!session.has_pending_intent());
    db.assert_claim(&session, member(6, vec![2])).unwrap();
    commit(&db, &session);
    assert!(db.claims_for(NodeId::from_raw(5)).is_empty());
    assert_eq!(db.claims_for(NodeId::from_raw(6)).len(), 1);
}

#[test]
fn history_stops_at_the_last_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(8, vec![1])).unwrap();
    db.commit(&session).unwrap();
    db.tombstone(
        &session,
        NodeId::from_raw(8),
        SpaceId(1),
        Kind::new("member"),
    )
    .unwrap();
    db.commit(&session).unwrap();
    db.assert_claim(&session, member(8, vec![3])).unwrap();
    db.commit(&session).unwrap();
    let history = db.history(NodeId::from_raw(8), ReadView::Live);
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].payload(), &[3]);
}

#[test]
fn as_of_hides_later_surface_revisions() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(9, vec![1])).unwrap();
    let first = db.commit(&session).unwrap();
    let revision = db
        .fetch_latest(NodeId::from_raw(9), ReadView::Live)
        .unwrap()
        .revision();
    db.assert_claim(&session, member(9, vec![2])).unwrap();
    db.commit(&session).unwrap();
    let cut = db.cut_for_revision(session.id(), revision).unwrap();
    let old = db
        .fetch_latest(NodeId::from_raw(9), ReadView::Sealed(&cut))
        .unwrap();
    assert_eq!(old.payload(), &[1]);
    assert_eq!(
        db.fetch_latest(NodeId::from_raw(9), ReadView::Live)
            .unwrap()
            .payload(),
        &[2]
    );
    assert_eq!(first.vector.get(session.id()), Some(revision));
}

#[test]
fn reopen_rebuilds_latest_live_and_tag_maps() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let mut tags = TagSet::new();
    tags.insert(TagId(16), 4);
    db.assert_claim(&session, member(10, vec![1]).with_tags(tags))
        .unwrap();
    db.commit(&session).unwrap();
    drop(session);
    drop(db);
    let started = std::time::Instant::now();
    let reopened = InfiniteDb::open(dir.path()).unwrap();
    let elapsed = started.elapsed();
    assert_eq!(
        reopened.live_ids(SpaceId(1), None, ReadView::Live),
        vec![NodeId::from_raw(10)]
    );
    assert_eq!(
        reopened.find_by_tag(SpaceId(1), None, TagId(16), 4, ReadView::Live),
        vec![NodeId::from_raw(10)]
    );
    assert!(elapsed < Duration::from_secs(5), "reopen took {elapsed:?}");
}

#[test]
fn commit_log_grows_with_commits_not_sessions_squared() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let mut first = None;
    for i in 0..40u128 {
        let session = db.open_session().unwrap();
        db.assert_claim(&session, member(100 + i, vec![i as u8]))
            .unwrap();
        db.commit(&session).unwrap();
        if first.is_none() {
            first = Some((
                session.id(),
                db.fetch_latest(NodeId::from_raw(100), ReadView::Live)
                    .unwrap()
                    .revision(),
            ));
        }
        session.close().unwrap();
    }
    drop(db);
    let bytes = std::fs::metadata(dir.path().join("meta").join("commits.bin"))
        .unwrap()
        .len();
    assert!(
        bytes < 8_000,
        "commit log stored full vectors: {bytes} bytes"
    );
    let reopened = InfiniteDb::open(dir.path()).unwrap();
    let (session, revision) = first.unwrap();
    let cut = reopened.cut_for_revision(session, revision).unwrap();
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(100), ReadView::Sealed(&cut))
            .unwrap()
            .payload(),
        &[0]
    );
    assert!(
        reopened
            .fetch_latest(NodeId::from_raw(139), ReadView::Sealed(&cut))
            .is_none()
    );
}
