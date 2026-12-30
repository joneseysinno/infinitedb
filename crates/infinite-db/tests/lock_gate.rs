//! INV-WRITE-LOCAL. Eight sessions writing unrelated ids must not record a
//! shared lock acquisition. Every Mutex, RwLock, and unwrap_lock in `src/`
//! is either on the allow-list or the test fails.
//!
//! The shared derivation channel is the exception in D-050-18. This test
//! does not scan for channels.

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

/// Files that may name a lock. A new file that grows a Mutex, RwLock,
/// `.lock()`, or `unwrap_lock` fails until it is added here with a reason.
///
/// Indexes publish through `ArcSwap`. The wait condvar wakes a commit when
/// the derivation thread finishes a batch. `write.rs` holds the D-050-25
/// commit gate: embedded commits share it, a checkpoint takes it exclusive.
/// `block_cache.rs` guards the database's decoded-block cache: a read of an
/// evicted block, a seal, and a compaction take it, never a commit's
/// publish (D-050-51).
/// `durability.rs` exists only under an opt-in durability window
/// (D-050-52): commits share its write hold so a cut is one instant.
const ALLOWED_LOCK_FILES: &[&str] = &[
    "block_cache.rs",
    "durability.rs",
    "lock_audit.rs",
    "session.rs",
    "session_wal.rs",
    "session_wal_store.rs",
    "watermark.rs",
    "derivation/watermark.rs",
    "branch_overlay.rs",
    "write_queue.rs",
    "write.rs",
    "server/session.rs",
    // Whose request runs next (D-050-81). Taken per request, not inside one.
    "server/executor.rs",
    // Who holds a connection (D-050-82). Taken around a request, not inside.
    "server/slots.rs",
    // Who queued which id: held for one lookup, by server requests only.
    "server/queued.rs",
    "index/mod.rs",
    // One ingest call's own byte budget and batch queue (D-050-55); no
    // other session or ingest ever takes them.
    "ingest.rs",
    // Recording past commits (D-050-67) holds what a checkpoint holds, once
    // in the life of a ledger from 0.5.0.
    "commit_backfill.rs",
    // The replica id and foreign-writer map (CF2, D-050-62). Only a
    // cross-replica import, export or origin lookup takes them, never a
    // session's own commit.
    "replica.rs",
    // Who runs next on the index and log threads, and one worker's own
    // state (D-050-70). A commit takes the ready queue's lock to wake a
    // worker, as sending on the channel takes the channel's.
    "task_pool.rs",
    // The threads that write sealed blocks take their next job under it. A
    // shard's I/O thread hands one over when its tail is full (D-050-80).
    "seal_pool.rs",
    // Hands work out to the threads of one open or rebuild (D-050-87). No
    // commit takes it.
    "parallel.rs",
    // Holds the signal that the log's worker has stopped, for drop.
    "commit_log.rs",
];

#[test]
fn every_lock_site_is_on_the_allow_list() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut offenders = Vec::new();
    visit(&root, &root, &mut offenders);
    assert!(
        offenders.is_empty(),
        "lock sites outside the allow-list:\n{}",
        offenders.join("\n")
    );
}

fn visit(root: &std::path::Path, dir: &std::path::Path, offenders: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_dir() {
            visit(root, &path, offenders);
            continue;
        }
        if path.extension().and_then(|ext| ext.to_str()) != Some("rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let names_a_lock = text.contains("Mutex")
            || text.contains("RwLock")
            || text.contains(".lock()")
            || text.contains("unwrap_lock")
            || text.contains("unwrap_read")
            || text.contains("unwrap_write");
        if !names_a_lock {
            continue;
        }
        let rel = path
            .strip_prefix(root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if !ALLOWED_LOCK_FILES.contains(&rel.as_str()) {
            offenders.push(rel);
        }
    }
}
