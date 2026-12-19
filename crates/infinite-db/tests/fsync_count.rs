//! Embedded commit makes exactly one fsync: the session WAL.

use std::sync::atomic::Ordering;

use infinite_db::commit_log::TEST_COMMIT_LOG_FSYNC_COUNT;
use infinite_db::session_wal::TEST_WAL_FSYNC_COUNT;
use infinite_db::shard::TEST_SHARD_FLUSH_FSYNC_COUNT;
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, SpaceId};

fn member(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        infinite_db::RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![1])
}

fn reset() {
    TEST_WAL_FSYNC_COUNT.store(0, Ordering::SeqCst);
    TEST_SHARD_FLUSH_FSYNC_COUNT.store(0, Ordering::SeqCst);
    TEST_COMMIT_LOG_FSYNC_COUNT.store(0, Ordering::SeqCst);
}

#[test]
fn embedded_commit_fsyncs_the_session_wal_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        OpenOptions {
            checkpoint_commits: 0,
            ..OpenOptions::default()
        },
    )
    .unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1)).unwrap();
    reset();
    db.commit(&session).unwrap();
    assert_eq!(TEST_WAL_FSYNC_COUNT.load(Ordering::SeqCst), 1);
    assert_eq!(TEST_SHARD_FLUSH_FSYNC_COUNT.load(Ordering::SeqCst), 0);
    assert_eq!(TEST_COMMIT_LOG_FSYNC_COUNT.load(Ordering::SeqCst), 0);

    db.assert_claim(&session, member(2)).unwrap();
    assert_eq!(
        TEST_WAL_FSYNC_COUNT.load(Ordering::SeqCst),
        1,
        "assert_claim added an fsync outside commit"
    );
    reset();
    db.commit(&session).unwrap();
    assert_eq!(TEST_WAL_FSYNC_COUNT.load(Ordering::SeqCst), 1);
    assert_eq!(TEST_SHARD_FLUSH_FSYNC_COUNT.load(Ordering::SeqCst), 0);
    assert_eq!(TEST_COMMIT_LOG_FSYNC_COUNT.load(Ordering::SeqCst), 0);
}
