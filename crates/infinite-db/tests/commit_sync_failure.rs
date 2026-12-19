//! B2: a WAL sync failure in `commit` must not resurrect that commit later.
//! This stays its own test binary because the injection flag is process-global.

mod common;

use std::sync::atomic::Ordering;

use infinite_db::session_wal::{TEST_FAIL_SESSION_WAL_SYNC, TEST_FAIL_SESSION_WAL_SYNC_ARMED};
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, ReadView, SpaceId};

use common::crash::{capture_checkpointed, lose_unsynced};

fn member(id: u128, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        infinite_db::RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(payload)
}

fn arm_sync_fail() {
    TEST_FAIL_SESSION_WAL_SYNC.store(true, Ordering::SeqCst);
    TEST_FAIL_SESSION_WAL_SYNC_ARMED.store(true, Ordering::SeqCst);
}

fn disarm_sync_fail() {
    TEST_FAIL_SESSION_WAL_SYNC_ARMED.store(false, Ordering::SeqCst);
    TEST_FAIL_SESSION_WAL_SYNC.store(false, Ordering::SeqCst);
}

#[test]
#[ignore = "B2, fixed in phase 2"]
fn a_failed_commit_comes_back_with_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        OpenOptions {
            checkpoint_commits: 0,
            ..OpenOptions::default()
        },
    )
    .unwrap();
    capture_checkpointed(dir.path());
    let session = db.open_session().unwrap();

    db.assert_claim(&session, member(1, vec![1])).unwrap();
    arm_sync_fail();
    let failed = db.commit(&session);
    disarm_sync_fail();
    assert!(failed.is_err(), "injected WAL sync must fail the commit");
    assert!(
        db.fetch_latest(NodeId::from_raw(1), ReadView::Live)
            .is_none()
    );

    db.assert_claim(&session, member(2, vec![2])).unwrap();
    db.commit(&session).unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    lose_unsynced(dir.path());
    let reopened = Database::open(dir.path()).unwrap();
    assert!(
        reopened
            .fetch_latest(NodeId::from_raw(1), ReadView::Live)
            .is_none(),
        "a commit that returned Err was admitted on reopen"
    );
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(2), ReadView::Live)
            .unwrap()
            .payload(),
        &[2]
    );
}
