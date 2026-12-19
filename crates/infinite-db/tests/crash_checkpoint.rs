//! B1: a checkpoint between `assert_claim` and `commit` must not drop the
//! buffered claim frames. Crash simulation restores shard lengths captured
//! after the last checkpoint.

mod common;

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

fn claim_present(db: &Database, id: u128) -> bool {
    db.fetch_latest(NodeId::from_raw(id), ReadView::Live)
        .is_some()
}

#[test]
#[ignore = "B1, fixed in phase 1"]
fn checkpoint_from_another_session_wipes_buffered_claim_frames() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    capture_checkpointed(dir.path());

    let pending = db.open_session().unwrap();
    db.assert_claim(&pending, member(11, vec![1])).unwrap();

    let other = db.open_session().unwrap();
    db.assert_claim(&other, member(12, vec![2])).unwrap();
    db.commit(&other).unwrap();
    db.checkpoint().unwrap();
    capture_checkpointed(dir.path());

    db.commit(&pending).unwrap();
    db.testing_skip_checkpoint();
    drop(pending);
    drop(other);
    drop(db);

    lose_unsynced(dir.path());
    let reopened = open_db(dir.path());
    assert!(
        claim_present(&reopened, 11),
        "commit returned Ok after a checkpoint wiped the buffered claim frames"
    );
    assert!(claim_present(&reopened, 12));
}

#[test]
#[ignore = "B1, fixed in phase 1"]
fn seal_between_assert_and_commit_in_one_session_loses_the_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    capture_checkpointed(dir.path());

    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(21, vec![3])).unwrap();
    db.seal().unwrap();
    capture_checkpointed(dir.path());
    db.commit(&session).unwrap();

    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    lose_unsynced(dir.path());
    let reopened = open_db(dir.path());
    assert!(
        claim_present(&reopened, 21),
        "assert_claim, seal, commit lost the Ok commit across a crash"
    );
}

#[test]
fn same_scenario_without_interleaving_survives() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    capture_checkpointed(dir.path());

    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(31, vec![4])).unwrap();
    db.commit(&session).unwrap();

    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    lose_unsynced(dir.path());
    let reopened = open_db(dir.path());
    assert!(claim_present(&reopened, 31));
}
