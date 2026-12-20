//! F-2 through F-10: atomic publish, latest reads, tags, discard, history, as-of.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Polarity, Role};
use infinite_db::write_queue::shard_index;
use infinite_db::{
    Claim, Database, EngineError, InfiniteDb, Kind, NodeId, ReadView, RevisionId, SpaceId, TagId,
    TagSet,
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
            .incident(
                NodeId::from_raw(1),
                Some(Polarity::Tail),
                None,
                ReadView::Live,
            )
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

#[test]
fn crash_before_checkpoint_recovers_the_commit_from_the_wal() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.testing_skip_checkpoint();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(21, vec![9])).unwrap();
    db.commit(&session).unwrap();
    let revision = db
        .fetch_latest(NodeId::from_raw(21), ReadView::Live)
        .unwrap()
        .revision();
    let sid = session.id();
    drop(session);
    drop(db);

    let reopened = Database::open(dir.path()).unwrap();
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(21), ReadView::Live)
            .unwrap()
            .payload(),
        &[9]
    );
    let cut = reopened.cut_for_revision(sid, revision).unwrap();
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(21), ReadView::Sealed(&cut))
            .unwrap()
            .payload(),
        &[9]
    );
}

fn edge(id: u128, kind: &str, tail: u128, head: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(kind),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("from"), NodeId::from_raw(tail)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("to"), NodeId::from_raw(head)).with_polarity(Polarity::Head),
    ])
}

#[test]
fn incident_kind_filter_reads_only_that_kind() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, vec![1])).unwrap();
    db.assert_claim(&session, member(2, vec![2])).unwrap();
    db.assert_claim(&session, member(3, vec![3])).unwrap();
    db.assert_claim(&session, edge(10, "flow", 1, 2)).unwrap();
    db.assert_claim(&session, edge(11, "link", 1, 3)).unwrap();
    db.assert_claim(&session, edge(12, "flow", 1, 3)).unwrap();
    db.commit(&session).unwrap();

    let hub = NodeId::from_raw(1);
    let flow = Kind::new("flow");
    let all = db.incident(hub, None, None, ReadView::Live).unwrap();
    assert_eq!(all.len(), 3);
    let only_flow = db.incident(hub, None, Some(&flow), ReadView::Live).unwrap();
    assert_eq!(
        only_flow.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![NodeId::from_raw(10), NodeId::from_raw(12)]
    );
    let tails = db
        .incident(hub, Some(Polarity::Tail), Some(&flow), ReadView::Live)
        .unwrap();
    assert_eq!(tails.len(), 2);

    db.assert_claim(&session, edge(10, "flow", 1, 2).with_tombstone(true))
        .unwrap();
    db.commit(&session).unwrap();
    assert_eq!(
        db.incident(hub, None, Some(&flow), ReadView::Live)
            .unwrap()
            .len(),
        1
    );

    let revision = db
        .fetch_latest(NodeId::from_raw(12), ReadView::Live)
        .unwrap()
        .revision();
    let cut = db.cut_for_revision(session.id(), revision).unwrap();
    assert_eq!(
        db.incident(hub, None, Some(&flow), ReadView::Sealed(&cut))
            .unwrap()
            .len(),
        2
    );

    db.assert_claim(&session, edge(12, "link", 1, 3)).unwrap();
    db.commit(&session).unwrap();
    assert!(
        db.incident(hub, None, Some(&flow), ReadView::Live)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        db.incident(hub, None, Some(&Kind::new("link")), ReadView::Live)
            .unwrap()
            .len(),
        2
    );
}

fn scoped(id: u128, scope: u64, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(scope),
        Kind::new("member"),
    )
    .with_payload(payload)
}

#[test]
fn live_ids_of_one_scope_ignores_other_scopes() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, scoped(1, 1, vec![1])).unwrap();
    for i in 0..200u128 {
        db.assert_claim(&session, scoped(100 + i, 2, vec![i as u8]))
            .unwrap();
    }
    db.commit(&session).unwrap();
    assert_eq!(
        db.live_ids(SpaceId(1), None, ReadView::Live),
        vec![NodeId::from_raw(1)]
    );
    let revision = db
        .fetch_latest(NodeId::from_raw(1), ReadView::Live)
        .unwrap()
        .revision();
    db.tombstone(
        &session,
        NodeId::from_raw(1),
        SpaceId(1),
        Kind::new("member"),
    )
    .unwrap();
    db.commit(&session).unwrap();
    assert!(db.live_ids(SpaceId(1), None, ReadView::Live).is_empty());
    let cut = db.cut_for_revision(session.id(), revision).unwrap();
    assert_eq!(
        db.live_ids(SpaceId(1), None, ReadView::Sealed(&cut)),
        vec![NodeId::from_raw(1)]
    );
}

#[test]
fn find_by_tag_filters_kind_after_a_kind_or_tag_change() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let mut tags = TagSet::new();
    tags.insert(TagId(16), 9);
    db.assert_claim(&session, member(4, vec![1]).with_tags(tags))
        .unwrap();
    db.commit(&session).unwrap();
    let member_kind = Kind::new("member");
    let other_kind = Kind::new("other");
    assert_eq!(
        db.find_by_tag(SpaceId(1), None, TagId(16), 9, ReadView::Live),
        vec![NodeId::from_raw(4)]
    );
    assert_eq!(
        db.find_by_tag(SpaceId(1), Some(&member_kind), TagId(16), 9, ReadView::Live),
        vec![NodeId::from_raw(4)]
    );
    assert!(
        db.find_by_tag(SpaceId(1), Some(&other_kind), TagId(16), 9, ReadView::Live)
            .is_empty()
    );

    let mut next = TagSet::new();
    next.insert(TagId(16), 8);
    db.assert_claim(
        &session,
        Claim::new(
            NodeId::from_raw(4),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("other"),
        )
        .with_payload(vec![2])
        .with_tags(next),
    )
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
    assert!(
        db.find_by_tag(SpaceId(1), Some(&member_kind), TagId(16), 8, ReadView::Live)
            .is_empty()
    );
    assert_eq!(
        db.find_by_tag(SpaceId(1), Some(&other_kind), TagId(16), 8, ReadView::Live),
        vec![NodeId::from_raw(4)]
    );
}

#[test]
fn sealed_fetch_latest_and_revision_count_match_history() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(7, vec![1])).unwrap();
    db.commit(&session).unwrap();
    db.assert_claim(&session, member(7, vec![2])).unwrap();
    db.commit(&session).unwrap();
    let second = db
        .fetch_latest(NodeId::from_raw(7), ReadView::Live)
        .unwrap()
        .revision();
    db.assert_claim(&session, member(7, vec![3])).unwrap();
    db.commit(&session).unwrap();
    db.tombstone(
        &session,
        NodeId::from_raw(7),
        SpaceId(1),
        Kind::new("member"),
    )
    .unwrap();
    db.commit(&session).unwrap();

    let cut = db.cut_for_revision(session.id(), second).unwrap();
    let sealed = db
        .fetch_latest(NodeId::from_raw(7), ReadView::Sealed(&cut))
        .unwrap();
    assert_eq!(sealed.payload(), &[2]);
    assert_eq!(
        db.revision_count(NodeId::from_raw(7), ReadView::Sealed(&cut), false),
        2
    );
    assert_eq!(
        db.revision_count(NodeId::from_raw(7), ReadView::Sealed(&cut), true),
        2
    );
    assert_eq!(
        db.revision_count(NodeId::from_raw(7), ReadView::Live, false),
        4
    );
    assert_eq!(
        db.revision_count(NodeId::from_raw(7), ReadView::Live, true),
        0
    );
    assert!(
        db.fetch_latest(NodeId::from_raw(7), ReadView::Live)
            .is_none()
    );

    let history: Vec<_> = db
        .fetch(NodeId::from_raw(7), ReadView::Sealed(&cut))
        .into_iter()
        .filter(|claim| !claim.tombstone())
        .collect();
    assert_eq!(history.last().unwrap().payload(), sealed.payload());
    assert_eq!(history.len() as u64, 2);
}

fn median_ns(mut samples: Vec<u128>) -> u128 {
    samples.sort();
    samples[samples.len() / 2]
}

#[test]
#[ignore]
fn f13_scope_and_commit_cost() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, scoped(1, 1, vec![1])).unwrap();
    db.commit(&session).unwrap();

    let mut live_small = Vec::new();
    for _ in 0..50 {
        let started = std::time::Instant::now();
        let ids = db.live_ids(SpaceId(1), None, ReadView::Live);
        live_small.push(started.elapsed().as_nanos());
        assert_eq!(ids, vec![NodeId::from_raw(1)]);
    }

    for i in 0..2_000u128 {
        db.assert_claim(&session, scoped(1_000 + i, 2, vec![1]))
            .unwrap();
    }
    db.commit(&session).unwrap();
    let mut live_large = Vec::new();
    for _ in 0..50 {
        let started = std::time::Instant::now();
        let ids = db.live_ids(SpaceId(1), None, ReadView::Live);
        live_large.push(started.elapsed().as_nanos());
        assert_eq!(ids, vec![NodeId::from_raw(1)]);
    }

    let mut tags = TagSet::new();
    tags.insert(TagId(16), 9);
    db.assert_claim(&session, scoped(2, 1, vec![2]).with_tags(tags))
        .unwrap();
    db.commit(&session).unwrap();
    let mut tag_samples = Vec::new();
    for _ in 0..50 {
        let started = std::time::Instant::now();
        let ids = db.find_by_tag(SpaceId(1), None, TagId(16), 9, ReadView::Live);
        tag_samples.push(started.elapsed().as_nanos());
        assert_eq!(ids, vec![NodeId::from_raw(2)]);
    }

    for n in 0..400u16 {
        db.assert_claim(&session, member(7, n.to_le_bytes().to_vec()))
            .unwrap();
        db.commit(&session).unwrap();
    }
    let revision = db
        .fetch_latest(NodeId::from_raw(7), ReadView::Live)
        .unwrap()
        .revision();
    let cut = db.cut_for_revision(session.id(), revision).unwrap();
    let mut sealed_latest = Vec::new();
    for _ in 0..50 {
        let started = std::time::Instant::now();
        let claim = db
            .fetch_latest(NodeId::from_raw(7), ReadView::Sealed(&cut))
            .unwrap();
        sealed_latest.push(started.elapsed().as_nanos());
        assert_eq!(claim.payload(), &399u16.to_le_bytes());
    }

    let mut fresh_puts = Vec::new();
    for i in 0..40u128 {
        db.assert_claim(&session, member(10_000 + i, vec![1]))
            .unwrap();
        let started = std::time::Instant::now();
        db.commit(&session).unwrap();
        fresh_puts.push(started.elapsed().as_nanos());
    }
    let mut long_puts = Vec::new();
    for n in 0..40u16 {
        db.assert_claim(&session, member(7, n.to_le_bytes().to_vec()))
            .unwrap();
        let started = std::time::Instant::now();
        db.commit(&session).unwrap();
        long_puts.push(started.elapsed().as_nanos());
    }

    eprintln!(
        "live_ids small p50 {} ns; live_ids after 2000 other ids p50 {} ns; find_by_tag p50 {} ns; sealed fetch_latest 400-rev p50 {} ns; fresh put p50 {} ns; 400-rev put p50 {} ns",
        median_ns(live_small),
        median_ns(live_large),
        median_ns(tag_samples),
        median_ns(sealed_latest),
        median_ns(fresh_puts),
        median_ns(long_puts),
    );
}

/// C3: a reader that looks at two shards while two-shard intents commit.
/// Each commit writes the same counter into an id on each shard; a reader
/// that sees the two counters differ has seen half of an intent.
#[test]
fn a_live_view_never_sees_half_of_a_cross_shard_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let (left, right) = two_shard_ids();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut torn = 0u64;
            let mut reads = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let view = db.live_view();
                let a = view.fetch_latest(NodeId::from_raw(left));
                let b = view.fetch_latest(NodeId::from_raw(right));
                if a.map(|c| c.payload().to_vec()) != b.map(|c| c.payload().to_vec()) {
                    torn += 1;
                }
                reads += 1;
            }
            (torn, reads)
        })
    };
    let session = db.open_session().unwrap();
    for n in 0..1_500u32 {
        let payload = n.to_be_bytes().to_vec();
        db.assert_claim(&session, member(left, payload.clone()))
            .unwrap();
        db.assert_claim(&session, member(right, payload)).unwrap();
        db.commit(&session).unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let (torn, reads) = reader.join().unwrap();
    assert!(reads > 0);
    assert_eq!(torn, 0, "{torn} of {reads} reads saw half a commit");
}

/// C3: `live_ids` spans every shard. Each commit adds a pair of new ids on
/// two shards, so a whole picture always holds an even count.
#[test]
fn live_ids_never_count_half_of_a_cross_shard_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let scope = SpaceId(7);
    let mut pairs = Vec::new();
    let mut next = 1u128;
    while pairs.len() < 600 {
        let a = next;
        let mut b = a + 1;
        while shard_index(NodeId::from_raw(b), 8) == shard_index(NodeId::from_raw(a), 8) {
            b += 1;
        }
        pairs.push((a, b));
        next = b + 1;
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut odd = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                if db.live_ids(scope, None, ReadView::Live).len() % 2 == 1 {
                    odd += 1;
                }
            }
            odd
        })
    };
    let session = db.open_session().unwrap();
    for (a, b) in pairs {
        for id in [a, b] {
            db.assert_claim(
                &session,
                Claim::new(
                    NodeId::from_raw(id),
                    RevisionId::ZERO,
                    scope,
                    Kind::new("member"),
                ),
            )
            .unwrap();
        }
        db.commit(&session).unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(reader.join().unwrap(), 0);
    assert_eq!(db.live_ids(scope, None, ReadView::Live).len(), 1_200);
}

#[test]
fn a_held_live_view_keeps_its_picture() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, vec![1])).unwrap();
    db.commit(&session).unwrap();
    let before = db.live_view();
    db.assert_claim(&session, member(1, vec![2])).unwrap();
    db.assert_claim(&session, member(2, vec![2])).unwrap();
    db.commit(&session).unwrap();
    assert_eq!(
        before.fetch_latest(NodeId::from_raw(1)).unwrap().payload(),
        &[1]
    );
    assert!(before.fetch_latest(NodeId::from_raw(2)).is_none());
    assert_eq!(before.live_ids(SpaceId(1), None).len(), 1);
    let after = db.live_view();
    assert_eq!(
        after.fetch_latest(NodeId::from_raw(1)).unwrap().payload(),
        &[2]
    );
    assert_eq!(after.history(NodeId::from_raw(1)).len(), 2);
    assert_eq!(after.query(SpaceId(1)).len(), 2);
}

// H3: a failure after the WAL fsync used to look like any other `Err`,
// though reopen admits the intent. A caller that retried wrote it twice.
#[test]
fn a_failure_after_the_wal_fsync_says_the_intent_is_committed() {
    let dir = tempfile::tempdir().unwrap();
    let (left, right) = two_shard_ids();
    {
        let db = Database::open(dir.path()).unwrap();
        let session = db.open_session().unwrap();
        db.assert_claim(&session, member(left, vec![1])).unwrap();
        db.assert_claim(&session, member(right, vec![1])).unwrap();
        db.testing_fail_next_shard_hold();
        let err = match db.commit(&session) {
            Err(err) => err,
            Ok(_) => panic!("the injected hold failure must fail the commit"),
        };
        assert!(err.is_committed(), "{err}");
        assert!(matches!(err, EngineError::CommittedWithError(_)));
        // The shards that held the batch released it: later commits on the
        // same shards publish, seal, and checkpoint as usual.
        db.assert_claim(&session, member(left, vec![2])).unwrap();
        db.assert_claim(&session, member(right, vec![2])).unwrap();
        db.commit(&session).unwrap();
        db.seal().unwrap();
        db.checkpoint().unwrap();
    }
    let db = Database::open(dir.path()).unwrap();
    for id in [left, right] {
        let history = db.history(NodeId::from_raw(id), ReadView::Live);
        let payloads: Vec<_> = history
            .iter()
            .map(|claim| claim.payload().to_vec())
            .collect();
        assert_eq!(payloads, vec![vec![1], vec![2]], "id {id}");
    }
}

#[test]
fn a_validation_error_is_not_committed() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let err = match db.commit_session_intent(
        &session,
        &db.sync_session_wal(&db.open_session().unwrap()).unwrap(),
    ) {
        Err(err) => err,
        Ok(_) => panic!("a token from another session must be refused"),
    };
    assert!(!err.is_committed());
}

// M8: "latest" is stamp order, and a claim is stamped when it is asserted.
// The commit that returns last is not always the value reads return; the
// outcome now says so.
#[test]
fn a_commit_whose_value_is_already_superseded_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let slow = db.open_session().unwrap();
    db.assert_claim(&slow, member(5, vec![1])).unwrap();
    let fast = db.open_session().unwrap();
    db.assert_claim(&fast, member(5, vec![2])).unwrap();
    let first = db.commit(&fast).unwrap();
    assert!(first.superseded.is_empty());
    let last = db.commit(&slow).unwrap();
    assert_eq!(last.superseded, vec![NodeId::from_raw(5)]);
    assert_eq!(last.collisions.len(), 1, "the earlier write is a collision");
    assert_eq!(
        db.fetch_latest(NodeId::from_raw(5), ReadView::Live)
            .unwrap()
            .payload(),
        &[2u8][..]
    );
}

// M8: collisions were computed from a view loaded before publish, so two
// commits racing on one id could each report none.
#[test]
fn of_two_racing_commits_on_one_id_at_least_one_reports_the_collision() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    for round in 0..200u128 {
        let id = 10_000 + round;
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let racers: Vec<_> = (0..2u8)
            .map(|payload| {
                let db = Arc::clone(&db);
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    let session = db.open_session().unwrap();
                    db.assert_claim(&session, member(id, vec![payload]))
                        .unwrap();
                    barrier.wait();
                    db.commit(&session).unwrap().collisions.len()
                })
            })
            .collect();
        let reported: usize = racers.into_iter().map(|racer| racer.join().unwrap()).sum();
        assert!(reported >= 1, "round {round}: neither commit saw the other");
    }
}
