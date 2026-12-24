//! Phase 4: commit outcome and file hygiene (S1, S2, S3, S4, S6).

use std::fs::{self, OpenOptions};
use std::io::Write;

use infinite_db::commit_log::{self, CommitRecord};
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions as DbOpenOptions, ReadView, SpaceId};

fn member(id: u128, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        infinite_db::RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(payload)
}

fn open_db(path: &std::path::Path, checkpoint_commits: u64) -> Database {
    Database::open_with(
        path,
        DbOpenOptions {
            checkpoint_commits,
            ..DbOpenOptions::default()
        },
    )
    .unwrap()
}

fn wal_path(root: &std::path::Path, session: u32) -> std::path::PathBuf {
    root.join("sessions").join(format!("{session}.wal"))
}

#[test]
fn commit_returns_ok_when_checkpoint_fails_and_health_clears_on_retry() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path(), 1);
    let session = db.open_session().unwrap();
    db.testing_fail_next_checkpoint();
    db.assert_claim(&session, member(61, vec![1])).unwrap();
    db.commit(&session).unwrap();
    assert!(
        db.checkpoint_health().is_some(),
        "checkpoint failure was not recorded"
    );
    db.assert_claim(&session, member(62, vec![2])).unwrap();
    db.commit(&session).unwrap();
    assert!(
        db.checkpoint_health().is_none(),
        "successful checkpoint did not clear health: {:?}",
        db.checkpoint_health()
    );
}

#[test]
fn failed_shard_hold_releases_the_unpublished_guard() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path(), 0);
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(71, vec![1])).unwrap();
    db.assert_claim(&session, member(72, vec![2])).unwrap();
    db.testing_fail_next_shard_hold();
    assert!(db.commit(&session).is_err());
    assert!(
        !db.testing_session_held(session.id()),
        "unpublished hold leaked after shard-hold failure"
    );
    db.checkpoint().unwrap();
    assert!(
        wal_path(dir.path(), session.id().0).exists(),
        "checkpoint truncated a WAL whose unpublished durable intent still needs recovery"
    );
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);
    let reopened = Database::open(dir.path()).unwrap();
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(71), ReadView::Live)
            .unwrap()
            .payload(),
        &[1]
    );
}

#[test]
fn gc_keeps_an_unreadable_session_log() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path(), 0);
    let session = db.open_session().unwrap();
    let sid = session.id().0;
    db.assert_claim(&session, member(81, vec![1])).unwrap();
    db.commit(&session).unwrap();
    drop(session);

    let path = wal_path(dir.path(), sid);
    assert!(path.exists());
    let mut bytes = fs::read(&path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    fs::write(&path, bytes).unwrap();

    let _ = db.checkpoint();
    assert!(path.exists(), "gc deleted a session log it failed to read");
}

#[test]
fn interrupted_commits_rewrite_leaves_history_intact() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path(), 0);
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(91, vec![1])).unwrap();
    db.commit(&session).unwrap();
    let revision = db
        .fetch_latest(NodeId::from_raw(91), ReadView::Live)
        .unwrap()
        .revision();
    let session_id = session.id();
    db.checkpoint().unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    let tmp = dir.path().join("meta").join("commits.bin.tmp");
    fs::write(&tmp, b"interrupted rewrite").unwrap();

    let reopened = Database::open(dir.path()).unwrap();
    assert!(!tmp.exists(), "commits.bin.tmp survived open");
    reopened
        .cut_for_revision(session_id, revision)
        .expect("as-of history lost after interrupted rewrite");
}

fn write_v1_commits(path: &std::path::Path, records: &[CommitRecord]) {
    let mut bytes = Vec::from(&b"IDB_CMT2"[..]);
    let mut previous = std::collections::BTreeMap::new();
    for record in records {
        let delta: Vec<_> = record
            .vector
            .iter()
            .filter(|(session, revision)| previous.get(*session) != Some(*revision))
            .map(|(session, revision)| (*session, *revision))
            .collect();
        bytes.extend_from_slice(&record.session.0.to_le_bytes());
        bytes.extend_from_slice(&record.first.stamp().pack().to_le_bytes());
        bytes.extend_from_slice(&record.last.stamp().pack().to_le_bytes());
        bytes.extend_from_slice(&(delta.len() as u32).to_le_bytes());
        for (session, revision) in &delta {
            bytes.extend_from_slice(&session.0.to_le_bytes());
            bytes.extend_from_slice(&revision.stamp().pack().to_le_bytes());
            previous.insert(*session, *revision);
        }
    }
    fs::write(path, bytes).unwrap();
}

#[test]
fn zero_filled_commits_bin_does_not_invent_records() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path(), 0);
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(101, vec![1])).unwrap();
    db.commit(&session).unwrap();
    db.checkpoint().unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    let path = dir.path().join("meta").join("commits.bin");
    let root = infinite_db::open::testing_root(dir.path());
    let before = commit_log::load(&root).unwrap().len();
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&[0u8; 4096]).unwrap();
    file.flush().unwrap();
    drop(file);

    let reopened = Database::open(dir.path()).unwrap();
    let after = commit_log::load(&root).unwrap().len();
    assert_eq!(after, before);
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(101), ReadView::Live)
            .unwrap()
            .payload(),
        &[1]
    );
}

#[test]
fn v1_commits_bin_converts_to_v2_on_open() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path(), 0);
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(111, vec![1])).unwrap();
    db.commit(&session).unwrap();
    db.checkpoint().unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    let records = commit_log::load(dir.path()).unwrap();
    assert!(!records.is_empty());
    let path = dir.path().join("meta").join("commits.bin");
    write_v1_commits(&path, &records);
    let checkpoint = dir.path().join("meta").join("checkpoint.bin");
    let _ = fs::remove_file(checkpoint);

    let reopened = Database::open(dir.path()).unwrap();
    let magic = fs::read(&path).unwrap();
    assert_eq!(&magic[..8], b"IDB_CMT4");
    assert_eq!(commit_log::load(dir.path()).unwrap().len(), records.len());
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(111), ReadView::Live)
            .unwrap()
            .payload(),
        &[1]
    );
}
