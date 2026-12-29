//! SES opens one session per command (feedback F-1). These check that the
//! pattern costs about one commit, not seven fsyncs (F-11), and stays safe.

use std::sync::Mutex;
use std::sync::atomic::Ordering;

use infinite_db::session_wal::{HEADER_LEN, TEST_WAL_FSYNC_COUNT};
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId};

fn member(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![1])
}

fn apply(db: &Database, id: u128) -> u32 {
    let session = db.open_session().unwrap();
    let sid = session.id().0;
    db.assert_claim(&session, member(id)).unwrap();
    db.commit(&session).unwrap();
    sid
}

/// The fsync counter is global, so tests here run one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

fn counters_session(root: &std::path::Path) -> u32 {
    let root = infinite_db::open::testing_root(root);
    let counters = infinite_db::persisted_counters::load_counters(&root);
    counters.unwrap().next_session
}

#[test]
fn a_session_per_apply_fsyncs_its_log_once() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    apply(&db, 1);
    for id in 2..20u128 {
        let before = TEST_WAL_FSYNC_COUNT.load(Ordering::SeqCst);
        let session = db.open_session().unwrap();
        assert_eq!(
            TEST_WAL_FSYNC_COUNT.load(Ordering::SeqCst),
            before,
            "open_session fsynced a log"
        );
        db.assert_claim(&session, member(id)).unwrap();
        db.commit(&session).unwrap();
        drop(session);
        assert_eq!(
            TEST_WAL_FSYNC_COUNT.load(Ordering::SeqCst),
            before + 1,
            "one apply is one log fsync (apply {id})"
        );
    }
}

#[test]
fn session_ids_are_leased_and_never_reused_after_a_crash() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let mut seen = std::collections::BTreeSet::new();
    let db = Database::open(dir.path()).unwrap();
    let first = apply(&db, 1);
    seen.insert(first);
    let on_disk = counters_session(dir.path());
    assert!(
        on_disk > first + 1,
        "the first mint reserves a lease: file says {on_disk}"
    );
    for id in 2..10u128 {
        assert!(seen.insert(apply(&db, id)));
    }
    assert_eq!(
        counters_session(dir.path()),
        on_disk,
        "ids inside the lease do not rewrite counters.bin"
    );
    let highest = *seen.iter().max().unwrap();
    // No close or checkpoint: reopen is a crash for the lease.
    db.testing_release_folder();
    std::mem::forget(db);

    let db = Database::open(dir.path()).unwrap();
    let next = apply(&db, 100);
    assert!(next > highest, "reopen minted {next} after {highest}");
    assert!(next >= on_disk);
    for id in 1..10u128 {
        assert!(
            db.fetch_latest(NodeId::from_raw(id), ReadView::Live)
                .is_some(),
            "claim {id} lost"
        );
    }
}

#[test]
fn a_lease_runs_out_and_the_next_one_is_persisted_first() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let mut last = 0;
    for id in 1..=(infinite_db::session::SESSION_ID_LEASE as u128 * 2 + 3) {
        last = apply(&db, id);
        assert!(
            counters_session(dir.path()) > last,
            "counters.bin names {} but {last} is minted",
            counters_session(dir.path())
        );
    }
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert!(apply(&db, 10_000) > last);
}

#[test]
fn a_log_that_never_synced_reads_as_empty() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    apply(&db, 1);
    drop(db);
    let sessions = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    // A crash after create and before the first group sync: the file can
    // be empty or hold part of its header.
    std::fs::write(sessions.join("900.wal"), b"").unwrap();
    std::fs::write(sessions.join("901.wal"), &b"IDB_SWAL"[..5]).unwrap();
    assert!((b"IDB_SWAL".len() as u64) < HEADER_LEN);

    let db = Database::open(dir.path()).unwrap();
    assert!(
        db.fetch_latest(NodeId::from_raw(1), ReadView::Live)
            .is_some()
    );
    apply(&db, 2);
    drop(db);
    let left: Vec<_> = std::fs::read_dir(&sessions)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with("90"))
        .collect();
    assert!(left.is_empty(), "never-synced logs left behind: {left:?}");
}

#[test]
fn commits_delete_covered_session_logs_a_few_at_a_time() {
    let _serial = SERIAL.lock().unwrap_or_else(|held| held.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        OpenOptions {
            checkpoint_commits: 50,
            checkpoint_overhead: None,
            ..OpenOptions::default()
        },
    )
    .unwrap();
    let logs = || {
        std::fs::read_dir(dir.path().join("sessions"))
            .unwrap()
            .count()
    };
    let mut before = 0;
    for id in 0..500 {
        let session = db.open_session().unwrap();
        db.assert_claim(&session, member(id)).unwrap();
        db.commit(&session).unwrap();
        drop(session);
        let now = logs();
        assert!(before <= now + 2, "commit {id} deleted {}", before - now);
        assert!(now <= 101, "{now} logs are waiting after commit {id}");
        before = now;
    }
    db.checkpoint().unwrap();
    assert_eq!(logs(), 0, "an explicit checkpoint deletes them all");
}
