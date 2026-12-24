//! A ledger opened on a shared `EngineRuntime` starts no thread of its own
//! (D-050-70). Alone in its file: it counts the threads of the process.
#![cfg(target_os = "linux")]

use infinite_db::{
    Claim, Database, EngineRuntime, Kind, NodeId, OpenOptions, RevisionId, RuntimeOptions, SpaceId,
};

fn own_threads() -> usize {
    std::fs::read_dir("/proc/self/task").unwrap().count()
}

#[test]
fn a_ledger_more_costs_no_thread_more() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = EngineRuntime::new(RuntimeOptions {
        io_threads: 2,
        index_threads: 2,
        block_cache_bytes: None,
    })
    .unwrap();
    // Two for shards, one to seal, two for indexes, two for commit logs.
    assert_eq!(runtime.threads(), 7);
    let with_runtime = own_threads();
    let mut open = Vec::new();
    for n in 0..12u128 {
        let options = OpenOptions {
            runtime: Some(runtime.clone()),
            ..OpenOptions::default()
        };
        let db = Database::open_with(dir.path().join(n.to_string()), options).unwrap();
        let session = db.open_session().unwrap();
        let claim = Claim::new(
            NodeId::from_raw(n),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("line"),
        );
        db.assert_claim(&session, claim).unwrap();
        let durable = db.sync_session_wal(&session).unwrap();
        db.commit_session_intent(&session, &durable).unwrap();
        assert_eq!(db.query(SpaceId(1)).len(), 1);
        open.push(db);
    }
    assert_eq!(own_threads(), with_runtime);
}
