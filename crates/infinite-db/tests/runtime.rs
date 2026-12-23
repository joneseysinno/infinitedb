//! Ledgers that share one `EngineRuntime` (D-050-70, SES feedback F-22).

use infinite_db::claim::Endpoint;
use infinite_db::{
    Claim, Database, EngineRuntime, Kind, NodeId, OpenOptions, RevisionId, RuntimeOptions, SpaceId,
};

const SPACE: SpaceId = SpaceId(1);

fn runtime(block_cache_bytes: Option<u64>) -> EngineRuntime {
    EngineRuntime::new(RuntimeOptions {
        io_threads: 2,
        index_threads: 2,
        block_cache_bytes,
    })
    .unwrap()
}

fn sharing(runtime: &EngineRuntime) -> OpenOptions {
    OpenOptions {
        runtime: Some(runtime.clone()),
        ..OpenOptions::default()
    }
}

fn claim(id: u128, about: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SPACE,
        Kind::new("line"),
    )
    .with_payload(vec![id as u8; 200])
    .with_endpoints(vec![Endpoint::new("of".into(), NodeId::from_raw(about))])
}

fn write(db: &Database, ids: std::ops::Range<u128>, about: u128) {
    let session = db.open_session().unwrap();
    for id in ids {
        db.assert_claim(&session, claim(id, about)).unwrap();
        let durable = db.sync_session_wal(&session).unwrap();
        db.commit_session_intent(&session, &durable).unwrap();
    }
}

fn seen(db: &Database, about: u128) -> (usize, usize) {
    (
        db.query(SPACE).len(),
        db.incident(NodeId::from_raw(about), None, None).len(),
    )
}

#[test]
fn ledgers_written_at_once_keep_their_own_claims() {
    let dir = tempfile::tempdir().unwrap();
    let shared = runtime(Some(64 << 10));
    std::thread::scope(|scope| {
        for n in 0..8u128 {
            let (shared, path) = (&shared, dir.path().join(n.to_string()));
            scope.spawn(move || {
                let db = Database::open_with(&path, sharing(shared)).unwrap();
                write(&db, 0..(100 + n), 1_000);
                let expect = (100 + n as usize, 100 + n as usize);
                assert_eq!(seen(&db, 1_000), expect);
                drop(db);
                let again = Database::open_with(&path, sharing(shared)).unwrap();
                assert_eq!(seen(&again, 1_000), expect);
            });
        }
    });
    // Every ledger is closed, so none of their blocks stay.
    assert_eq!(shared.cached_bytes(), Some(0));
}

#[test]
fn closing_a_ledger_leaves_the_others_running() {
    let dir = tempfile::tempdir().unwrap();
    let shared = runtime(None);
    let stays = Database::open_with(dir.path().join("stays"), sharing(&shared)).unwrap();
    let goes = Database::open_with(dir.path().join("goes"), sharing(&shared)).unwrap();
    // The runtime lives as long as a ledger needs it.
    drop(shared);
    write(&goes, 0..5, 50);
    drop(goes);
    write(&stays, 0..5, 50);
    assert_eq!(seen(&stays, 50), (5, 5));
}

#[test]
fn one_budget_covers_every_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let budget = 256 << 10;
    let shared = runtime(Some(budget));
    let mut open = Vec::new();
    for n in 0..4u128 {
        let mut options = sharing(&shared);
        options.io.hot_segment_seal_threshold = 16;
        let db = Database::open_with(dir.path().join(n.to_string()), options).unwrap();
        write(&db, 0..600, 1_000);
        db.checkpoint().unwrap();
        assert_eq!(db.query(SPACE).len(), 600);
        open.push(db);
    }
    let held = shared.cached_bytes().unwrap();
    assert!(held > 0 && held <= budget, "{held} bytes held");
    let own: u64 = open
        .iter()
        .map(|db| db.block_cache_stats().resident_bytes)
        .sum();
    assert_eq!(own, held);
    // The first ledger's blocks were pushed out and read back the same.
    assert_eq!(seen(&open[0], 1_000), (600, 600));
}

/// One index thread runs the worker that feeds the partitions and the
/// partitions themselves. Neither may wait for the other on it.
#[test]
fn one_index_thread_is_enough() {
    let dir = tempfile::tempdir().unwrap();
    let shared = EngineRuntime::new(RuntimeOptions {
        io_threads: 1,
        index_threads: 1,
        block_cache_bytes: None,
    })
    .unwrap();
    let mut options = sharing(&shared);
    options.index_partitions = 8;
    let db = Database::open_with(dir.path(), options).unwrap();
    std::thread::scope(|scope| {
        for writer in 0..4u128 {
            let db = &db;
            scope.spawn(move || write(db, writer * 1_000..writer * 1_000 + 300, 9_999));
        }
    });
    assert_eq!(seen(&db, 9_999), (1_200, 1_200));
}
