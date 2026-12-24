//! Session stamping, WAL durability, intent checkpoints, and error records.
//!
//! These are the 0.4.1 assertions from `session_stamping`, `session_wal`,
//! `intent_checkpoint`, and the error half of `hypergraph_m5` / `hardening_wave_e`,
//! restated against claims.

use std::sync::Arc;
use std::thread;

use infinite_db::replication_gate::ReplicationGatePolicy;
use infinite_db::session_wal::HEADER_LEN;
use infinite_db::{
    Claim, Database, ErrorKind, ErrorRecordEntry, GLOBAL_SESSION, IntentOperationKind, Kind,
    NodeId, OpenOptions, OperationErrorRecord, OperationRevisionRange, SessionId, SessionWalReader,
    SpaceId,
};

fn session_files(dir: &std::path::Path) -> Vec<String> {
    let sessions = dir.join("sessions");
    if !sessions.exists() {
        return Vec::new();
    }
    let mut names: Vec<String> = std::fs::read_dir(sessions)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

fn commit(db: &Database, session: &infinite_db::WriteSession) {
    let durable = db.sync_session_wal(session).unwrap();
    if session.has_pending_intent() {
        db.commit_session_intent(session, &durable).unwrap();
    }
}

fn claim(id: u128, scope: u64, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        infinite_db::RevisionId::ZERO,
        SpaceId(scope),
        Kind::new("member"),
    )
    .with_payload(payload)
}

#[test]
fn implicit_session_zero_stays_legacy_compatible() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let rev = db.insert_legacy(SpaceId(1), vec![1]).unwrap();
    assert!(rev.is_global_legacy());
    assert_eq!(rev.session(), GLOBAL_SESSION);
    assert_eq!(rev.legacy_sequence(), 1);
}

#[test]
fn open_session_mints_distinct_hlc_stamps() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let s1 = db.open_session().unwrap();
    let s2 = db.open_session().unwrap();
    assert_ne!(s1.id(), s2.id());
    assert_ne!(s1.id().0, GLOBAL_SESSION);
    let a = s1.stamp().unwrap();
    let b = s1.stamp().unwrap();
    let c = s2.stamp().unwrap();
    assert!(a < b);
    assert_ne!(a.session(), c.session());
    assert!(!a.is_global_legacy());
    assert_eq!(a.session(), s1.id().0);
}

#[test]
fn concurrent_session_stamps_are_monotone_per_session() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    let mut handles = Vec::new();
    for _ in 0..4 {
        let db = Arc::clone(&db);
        handles.push(thread::spawn(move || {
            let session = db.open_session().unwrap();
            let mut prev = session.stamp().unwrap();
            for _ in 0..200 {
                let next = session.stamp().unwrap();
                assert!(prev < next);
                assert_eq!(next.session(), session.id().0);
                prev = next;
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
}

#[test]
fn read_txn_pins_per_session_vector() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let s1 = db.open_session().unwrap();
    let s2 = db.open_session().unwrap();
    db.assert_claim(&s1, claim(1, 1, vec![1])).unwrap();
    commit(&db, &s1);
    let txn = db.read();
    let vector = txn.version_vector();
    assert!(vector.get(SessionId(GLOBAL_SESSION)).is_some());
    assert!(vector.get(s1.id()).is_some());

    db.assert_claim(&s2, claim(2, 1, vec![2])).unwrap();
    commit(&db, &s2);
    assert_eq!(txn.query(SpaceId(1)).len(), 1);
    assert_eq!(db.query(SpaceId(1)).len(), 2);
}

#[test]
fn per_session_watermarks_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let slow = db.open_session().unwrap();
    let fast = db.open_session().unwrap();
    let held = slow.stamp().unwrap();
    let fast_rev = fast.stamp().unwrap();
    let slow_stable = db.stable_for_session(slow.id());
    let fast_stable = db.stable_for_session(fast.id());
    assert!(held > slow_stable);
    assert!(fast_rev > fast_stable);
    let vector = db.capture_version_vector();
    assert!(vector.get(slow.id()).is_some());
    assert!(vector.get(fast.id()).is_some());
    let expected = [
        slow_stable,
        fast_stable,
        db.stable_for_session(SessionId(GLOBAL_SESSION)),
    ]
    .into_iter()
    .min()
    .unwrap();
    assert_eq!(vector.scalar_meet(), expected);
}

#[test]
fn insert_with_session_survives_reopen_and_retires_the_wal() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, claim(7, 1, vec![42])).unwrap();
    commit(&db, &session);
    assert_eq!(db.query(SpaceId(1)).len(), 1);
    drop(db);

    let reopened = Database::open(dir.path()).unwrap();
    let rows = reopened.query(SpaceId(1));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].payload(), &[42]);
    assert_eq!(rows[0].revision().session(), sid.0);
    assert!(
        SessionWalReader::open(&infinite_db::open::testing_root(dir.path()), sid)
            .unwrap()
            .read_committed_claims()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn quarantine_corrupt_session_wal_does_not_block_open() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, claim(3, 1, vec![1])).unwrap();
    commit(&db, &session);
    drop(db);

    let wal_path = dir.path().join("sessions").join(format!("{}.wal", sid.0));
    let mut bytes = std::fs::read(&wal_path).unwrap();
    bytes[0] ^= 0xFF;
    std::fs::write(&wal_path, bytes).unwrap();

    let reopened = Database::open(dir.path()).unwrap();
    assert!(reopened.quarantined_session_wals().contains_key(&sid.0));
    assert_eq!(reopened.query(SpaceId(1)).len(), 1);
}

#[test]
fn retirement_requires_the_sealed_and_collision_gates() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, claim(4, 1, vec![7])).unwrap();
    commit(&db, &session);

    assert!(
        !db.retire_session_wal(sid).unwrap(),
        "a live writer still owns the log"
    );
    drop(session);
    db.checkpoint().unwrap();
    assert!(
        session_files(dir.path()).is_empty(),
        "embedded commit plus checkpoint retires the log: {:?}",
        session_files(dir.path())
    );
}

#[test]
fn uncommitted_session_writes_are_invisible_until_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, claim(5, 1, vec![9])).unwrap();
    assert!(db.query(SpaceId(1)).is_empty());
    let durable = db.sync_session_wal(&session).unwrap();
    assert!(db.query(SpaceId(1)).is_empty());
    db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(db.query(SpaceId(1)).len(), 1);
}

#[test]
fn durable_without_checkpoint_surfaces_an_interrupted_intent() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, claim(6, 1, vec![1])).unwrap();
    db.sync_session_wal(&session).unwrap();
    drop(session);
    drop(db);

    let reopened = Database::open(dir.path()).unwrap();
    assert!(reopened.query(SpaceId(1)).is_empty());
    let errors = reopened.query_operation_errors(SpaceId(1));
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].kind, ErrorKind::InterruptedSessionIntent);
    assert_eq!(errors[0].source_space, SpaceId(1));
    assert!(errors[0].entries[0].message.contains("without checkpoint"));
}

#[test]
fn commit_requires_a_fresh_durable_sync() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, claim(8, 1, vec![3])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.assert_claim(&session, claim(9, 1, vec![4])).unwrap();
    assert!(db.commit_session_intent(&session, &durable).is_err());
}

#[test]
fn session_wal_retains_the_intent_checkpoint_frame() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, claim(10, 1, vec![7])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    let outcome = db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(outcome.checkpoint.kind, IntentOperationKind::Insert);
    let frames = SessionWalReader::open(&infinite_db::open::testing_root(dir.path()), sid)
        .unwrap()
        .read_committed_frames()
        .unwrap();
    assert!(
        frames
            .iter()
            .any(|frame| matches!(frame, infinite_db::SessionWalFrame::Intent(_))),
        "a successful commit leaves the intent checkpoint on the WAL until checkpoint"
    );
    db.checkpoint().unwrap();
    let frames = SessionWalReader::open(&infinite_db::open::testing_root(dir.path()), sid)
        .unwrap()
        .read_committed_frames()
        .unwrap();
    assert!(
        frames.is_empty(),
        "checkpoint truncates the live log to its header"
    );
    let wal = dir.path().join("sessions").join(format!("{}.wal", sid.0));
    if !infinite_db::open::testing_encrypted() {
        assert_eq!(std::fs::metadata(&wal).unwrap().len(), HEADER_LEN);
    }
    drop(session);
    drop(db);
    let reopened = Database::open(dir.path()).unwrap();
    assert_eq!(reopened.query(SpaceId(1))[0].payload(), &[7]);
}

#[test]
fn a_second_revision_of_the_same_id_is_stored_and_reported() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, claim(11, 1, vec![1])).unwrap();
    commit(&db, &session);
    db.assert_claim(&session, claim(11, 1, vec![2])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    let outcome = db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(outcome.collisions.len(), 1);
    assert_eq!(outcome.collisions[0].node, NodeId::from_raw(11));
    assert_eq!(db.query(SpaceId(1)).len(), 1);
    assert_eq!(db.query_revisions(SpaceId(1)).len(), 2);
}

#[test]
fn dangling_endpoints_are_admitted() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let dangling = claim(12, 1, vec![]).with_endpoints(vec![
        infinite_db::claim::Endpoint::new(infinite_db::kind::Role::new("end"), NodeId::generate()),
        infinite_db::claim::Endpoint::new(infinite_db::kind::Role::new("end"), NodeId::generate()),
    ]);
    db.assert_claim(&session, dangling).unwrap();
    commit(&db, &session);
    assert_eq!(db.query(SpaceId(1)).len(), 1);
}

#[test]
fn import_commits_as_one_general_group() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.import_claims(
        &session,
        vec![
            claim(20, 1, vec![1]),
            claim(21, 1, vec![2]),
            claim(22, 1, vec![3]),
        ],
    )
    .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    let outcome = db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(outcome.checkpoint.kind, IntentOperationKind::General);
    assert_eq!(db.query(SpaceId(1)).len(), 3);
}

#[test]
fn error_records_persist_and_a_tombstone_resolves_them() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let record = OperationErrorRecord {
        kind: ErrorKind::ImportValidation,
        revision_range: OperationRevisionRange::single(infinite_db::RevisionId::legacy(1)),
        source_space: SpaceId(1),
        entries: vec![ErrorRecordEntry {
            index: 0,
            item_id: 1,
            class: ErrorKind::ImportValidation,
            message: "row 0 failed".into(),
        }],
    };
    let id = db.record_error(&session, record).unwrap();
    commit(&db, &session);
    assert_eq!(db.query_operation_errors(SpaceId(1)).len(), 1);
    drop(db);

    let db = Database::open(dir.path()).unwrap();
    assert_eq!(db.query_operation_errors(SpaceId(1)).len(), 1);
    let session = db.open_session().unwrap();
    db.resolve_error(&session, id).unwrap();
    commit(&db, &session);
    assert!(db.query_operation_errors(SpaceId(1)).is_empty());
}

#[test]
fn fifty_one_command_sessions_leave_no_session_files() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    for i in 0..51u128 {
        let session = db.open_session().unwrap();
        db.assert_claim(&session, claim(100 + i, 1, vec![i as u8]))
            .unwrap();
        commit(&db, &session);
        drop(session);
    }
    db.checkpoint().unwrap();
    assert!(
        session_files(dir.path()).is_empty(),
        "one session per command leaked files: {:?}",
        session_files(dir.path())
    );
    assert_eq!(db.query(SpaceId(1)).len(), 51);
}

#[test]
fn long_lived_session_truncates_the_wal_after_each_commit() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let sid = session.id();
    for i in 0..8u128 {
        db.assert_claim(&session, claim(200 + i, 1, vec![i as u8]))
            .unwrap();
        commit(&db, &session);
        let wal = dir.path().join("sessions").join(format!("{}.wal", sid.0));
        assert!(std::fs::metadata(&wal).unwrap().len() > HEADER_LEN);
    }
    db.checkpoint().unwrap();
    let wal = dir.path().join("sessions").join(format!("{}.wal", sid.0));
    assert_eq!(std::fs::metadata(&wal).unwrap().len(), HEADER_LEN);
    assert_eq!(db.query(SpaceId(1)).len(), 8);
    drop(session);
    drop(db);
    let reopened = Database::open(dir.path()).unwrap();
    assert_eq!(reopened.query(SpaceId(1)).len(), 8);
}

#[test]
fn close_after_commit_removes_wal_and_retire_marker() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, claim(30, 1, vec![3])).unwrap();
    commit(&db, &session);
    session.close().unwrap();
    db.checkpoint().unwrap();
    assert!(session_files(dir.path()).is_empty());
}

#[test]
fn close_refuses_a_pending_intent_and_drop_leaves_the_wal() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, claim(31, 1, vec![1])).unwrap();
    db.sync_session_wal(&session).unwrap();
    let cloned = session.clone();
    assert!(session.close().is_err());
    drop(cloned);
    let wal = dir.path().join("sessions").join(format!("{}.wal", sid.0));
    assert!(wal.exists());
    drop(db);

    let reopened = Database::open(dir.path()).unwrap();
    assert!(reopened.query(SpaceId(1)).is_empty());
    let errors = reopened.query_operation_errors(SpaceId(1));
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].kind, ErrorKind::InterruptedSessionIntent);
}

#[test]
fn required_replication_blocks_retirement_until_marked() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        OpenOptions {
            replication: ReplicationGatePolicy::Required,
            ..OpenOptions::default()
        },
    )
    .unwrap();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, claim(32, 1, vec![9])).unwrap();
    commit(&db, &session);
    let through = db.stable_for_session(sid);
    drop(session);
    let wal = dir.path().join("sessions").join(format!("{}.wal", sid.0));
    assert!(wal.exists(), "replication-required logs stay until marked");
    assert!(!db.retire_session_wal(sid).unwrap());
    db.mark_session_wal_replication_confirmed_through(sid, through)
        .unwrap();
    assert!(db.retire_session_wal(sid).unwrap());
    assert!(!wal.exists());
}

#[test]
fn open_garbage_collects_leftover_session_logs() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, claim(33, 1, vec![4])).unwrap();
    commit(&db, &session);
    drop(session);
    drop(db);

    let sessions = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let mut header = Vec::from(*b"IDB_SWAL");
    header.extend_from_slice(&HEADER_LEN.to_le_bytes());
    std::fs::write(sessions.join("99.wal"), header).unwrap();
    std::fs::write(sessions.join("99.retire"), [0u8; 67]).unwrap();
    std::fs::write(sessions.join("100.retire"), [0u8; 67]).unwrap();

    let reopened = Database::open(dir.path()).unwrap();
    assert_eq!(reopened.query(SpaceId(1))[0].payload(), &[4]);
    assert!(
        session_files(dir.path()).is_empty(),
        "open should collect leftover logs: {:?}",
        session_files(dir.path())
    );
}

#[test]
fn quarantined_corrupt_wal_is_not_garbage_collected() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, claim(34, 1, vec![1])).unwrap();
    commit(&db, &session);
    drop(db);

    let wal_path = dir.path().join("sessions").join(format!("{}.wal", sid.0));
    let mut bytes = std::fs::read(&wal_path).unwrap();
    bytes[0] ^= 0xFF;
    std::fs::write(&wal_path, bytes).unwrap();

    let reopened = Database::open(dir.path()).unwrap();
    assert!(reopened.quarantined_session_wals().contains_key(&sid.0));
    assert!(wal_path.exists());
    assert_eq!(reopened.query(SpaceId(1)).len(), 1);
}

#[test]
fn insert_legacy_many_checkpoints_once_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let revisions = {
        let db = Database::open(dir.path()).unwrap();
        let revisions = db
            .insert_legacy_many(SpaceId(1), (0..50u8).map(|n| vec![n]))
            .unwrap();
        assert_eq!(revisions.len(), 50);
        assert!(revisions.windows(2).all(|pair| pair[0] < pair[1]));
        // The handle drops without another checkpoint: the one at the end
        // of the batch is what makes it durable.
        db.testing_skip_checkpoint();
        revisions
    };
    let db = Database::open(dir.path()).unwrap();
    let payloads: Vec<Vec<u8>> = db
        .live_ids(SpaceId(1), None, infinite_db::ReadView::Live)
        .into_iter()
        .flat_map(|id| db.claims_for(id))
        .map(|claim| claim.payload().to_vec())
        .collect();
    assert_eq!(payloads.len(), revisions.len());
}

#[test]
fn merging_an_empty_batch_records_no_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.insert_legacy(SpaceId(1), vec![1]).unwrap();
    let commits = dir.path().join("meta").join("commits.bin");
    let before = std::fs::read(&commits).unwrap();
    db.merge_claims(Vec::new()).unwrap();
    assert_eq!(std::fs::read(&commits).unwrap(), before);
}
