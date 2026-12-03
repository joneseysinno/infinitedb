//! INV-WRITE-LOCAL. Eight sessions writing unrelated ids must not record a
//! shared lock acquisition. The write-path sources are also scanned so a
//! process-wide mutex cannot hide behind a counter that nobody increments.

use std::thread;

use infinite_db::{
    Claim, Database, Kind, NodeId, SpaceId, local_acquisitions, reset_lock_audit,
    shared_acquisitions,
};

fn claim(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        infinite_db::RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![id as u8])
}

#[test]
fn eight_sessions_writing_unrelated_ids_take_no_shared_lock() {
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(Database::open(dir.path()).unwrap());
    let mut sessions = Vec::new();
    for _ in 0..8 {
        sessions.push(db.open_session().unwrap());
    }
    reset_lock_audit();
    let mut handles = Vec::new();
    for (index, session) in sessions.into_iter().enumerate() {
        let db = std::sync::Arc::clone(&db);
        handles.push(thread::spawn(move || {
            db.assert_claim(&session, claim(100 + index as u128))
                .unwrap();
            let durable = db.sync_session_wal(&session).unwrap();
            db.commit_session_intent(&session, &durable).unwrap();
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(shared_acquisitions(), 0);
    assert!(local_acquisitions() >= 8);
    assert_eq!(db.query(SpaceId(1)).len(), 8);
}

#[test]
fn write_path_sources_do_not_name_a_shared_lock() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let files = [
        "write.rs",
        "import.rs",
        "write_queue.rs",
        "io_thread.rs",
        "group_commit.rs",
    ];
    let forbidden = [".lock()", "LockSite::Shared", "parking_lot", "lazy_static"];
    for file in files {
        let text = std::fs::read_to_string(root.join(file)).unwrap();
        for pattern in forbidden {
            assert!(
                !text.contains(pattern),
                "{file} contains {pattern}, which is a shared lock on the write path"
            );
        }
    }
}
