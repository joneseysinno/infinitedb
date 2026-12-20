//! B2: a WAL sync failure in `commit` must not resurrect that commit later.
//! This stays its own test binary because the injection flag is process-global.

mod common;

use std::sync::atomic::Ordering;
use std::sync::{Mutex, MutexGuard};

static INJECT: Mutex<()> = Mutex::new(());

fn inject_lock() -> MutexGuard<'static, ()> {
    INJECT.lock().unwrap_or_else(|poison| poison.into_inner())
}

use infinite_db::session_wal::{
    TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE, TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE_ARMED,
    TEST_FAIL_SESSION_WAL_ROLLBACK, TEST_FAIL_SESSION_WAL_ROLLBACK_ARMED,
    TEST_FAIL_SESSION_WAL_SYNC, TEST_FAIL_SESSION_WAL_SYNC_ARMED,
};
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

fn open_db(path: &std::path::Path) -> Database {
    Database::open_with(
        path,
        OpenOptions {
            checkpoint_commits: 0,
            ..OpenOptions::default()
        },
    )
    .unwrap()
}

fn arm_sync_fail() {
    TEST_FAIL_SESSION_WAL_SYNC.store(true, Ordering::SeqCst);
    TEST_FAIL_SESSION_WAL_SYNC_ARMED.store(true, Ordering::SeqCst);
}

fn disarm_sync_fail() {
    TEST_FAIL_SESSION_WAL_SYNC_ARMED.store(false, Ordering::SeqCst);
    TEST_FAIL_SESSION_WAL_SYNC.store(false, Ordering::SeqCst);
}

fn arm_fsync_after_write() {
    TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE.store(true, Ordering::SeqCst);
    TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE_ARMED.store(true, Ordering::SeqCst);
}

fn disarm_fsync_after_write() {
    TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE_ARMED.store(false, Ordering::SeqCst);
    TEST_FAIL_SESSION_WAL_FSYNC_AFTER_WRITE.store(false, Ordering::SeqCst);
}

fn failed_commit_does_not_come_back(arm: fn(), disarm: fn()) {
    let _guard = inject_lock();
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    capture_checkpointed(dir.path());
    let session = db.open_session().unwrap();

    db.assert_claim(&session, member(1, vec![1])).unwrap();
    arm();
    let failed = db.commit(&session);
    disarm();
    match failed {
        Err(err) => assert!(!err.is_committed(), "a failed WAL sync is not committed"),
        Ok(_) => panic!("injected WAL sync must fail the commit"),
    }
    assert!(
        db.fetch_latest(NodeId::from_raw(1), ReadView::Live)
            .is_none()
    );

    session.discard().unwrap();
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

#[test]
fn a_failed_commit_comes_back_with_the_next_one() {
    failed_commit_does_not_come_back(arm_sync_fail, disarm_sync_fail);
}

#[test]
fn a_failed_commit_after_write_does_not_come_back_with_the_next_one() {
    failed_commit_does_not_come_back(arm_fsync_after_write, disarm_fsync_after_write);
}

#[test]
fn retry_after_failed_commit_publishes_the_original_claims() {
    let _guard = inject_lock();
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(3, vec![3])).unwrap();
    arm_sync_fail();
    assert!(db.commit(&session).is_err());
    disarm_sync_fail();
    db.commit(&session).unwrap();
    assert_eq!(
        db.fetch_latest(NodeId::from_raw(3), ReadView::Live)
            .unwrap()
            .payload(),
        &[3]
    );
}

#[test]
fn discard_after_failed_commit_drops_the_original_claims() {
    let _guard = inject_lock();
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    capture_checkpointed(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(4, vec![4])).unwrap();
    arm_fsync_after_write();
    assert!(db.commit(&session).is_err());
    disarm_fsync_after_write();
    session.discard().unwrap();
    db.assert_claim(&session, member(5, vec![5])).unwrap();
    db.commit(&session).unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);
    lose_unsynced(dir.path());
    let reopened = Database::open(dir.path()).unwrap();
    assert!(
        reopened
            .fetch_latest(NodeId::from_raw(4), ReadView::Live)
            .is_none()
    );
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(5), ReadView::Live)
            .unwrap()
            .payload(),
        &[5]
    );
}

#[test]
fn poisoned_writer_refuses_appends_and_discard_succeeds() {
    let _guard = inject_lock();
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(6, vec![6])).unwrap();
    arm_fsync_after_write();
    TEST_FAIL_SESSION_WAL_ROLLBACK.store(true, Ordering::SeqCst);
    TEST_FAIL_SESSION_WAL_ROLLBACK_ARMED.store(true, Ordering::SeqCst);
    assert!(db.commit(&session).is_err());
    disarm_fsync_after_write();
    TEST_FAIL_SESSION_WAL_ROLLBACK_ARMED.store(false, Ordering::SeqCst);
    TEST_FAIL_SESSION_WAL_ROLLBACK.store(false, Ordering::SeqCst);

    let err = db
        .assert_claim(&session, member(7, vec![7]))
        .expect_err("poisoned session must refuse appends");
    let message = err.to_string();
    assert!(
        message.contains("poisoned"),
        "expected poisoned error, got {message}"
    );
    session.discard().unwrap();
}
