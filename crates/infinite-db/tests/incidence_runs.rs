//! D-050-58: incidence rows past a memory budget go to sorted run files.
//! Reads answer the same as with every row in memory, live and at a cut,
//! before and after a reopen, and the run folder is scratch.

use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Polarity, Role};
use infinite_db::{Claim, InfiniteDb, Kind, NodeId, OpenOptions, RevisionId, SpaceId};

fn edge(id: u128, tail: u128, head: u128, kind: &str) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(kind),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("from"), NodeId::from_raw(tail)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("to"), NodeId::from_raw(head)).with_polarity(Polarity::Head),
    ])
}

/// Three rounds: new edges onto a few hubs, then revisions that move some
/// edges to another hub or retire them.
fn load(db: &InfiniteDb) {
    for round in 0..3u128 {
        let session = db.open_session().unwrap();
        for i in 0..2_000u128 {
            let id = 1_000 + i;
            let hub = 10 + (i + round) % 5;
            let kind = if i % 2 == 0 { "contains" } else { "refers" };
            let mut claim = edge(id, id, hub, kind);
            if round == 2 && i % 7 == 0 {
                claim = claim.with_tombstone(true);
            }
            db.assert_claim(&session, claim).unwrap();
            if i % 250 == 249 {
                db.commit(&session).unwrap();
            }
        }
    }
}

fn spilling() -> OpenOptions {
    OpenOptions {
        // About a hundred rows per partition: many runs and merges.
        index_memory_bytes: Some(100 * 400 * 4),
        index_partitions: 4,
        ..OpenOptions::default()
    }
}

fn answers(db: &InfiniteDb) -> Vec<Vec<(NodeId, Polarity)>> {
    let mut out = Vec::new();
    let nodes = (10..15u128).chain([1_000, 1_007, 1_999]);
    for node in nodes {
        for kind in [None, Some(Kind::new("contains"))] {
            for polarity in [None, Some(Polarity::Head)] {
                let mut rows = db
                    .inner()
                    .incident(NodeId::from_raw(node), polarity, kind.as_ref());
                rows.sort_by_key(|(id, p)| (*id, *p as u8));
                out.push(rows);
            }
        }
    }
    out
}

#[test]
fn spilled_incidence_answers_the_same_and_survives_reopen() {
    let plain_dir = tempfile::tempdir().unwrap();
    let plain = InfiniteDb::open(plain_dir.path()).unwrap();
    load(&plain);
    plain.wait_indexes().unwrap();
    let want = answers(&plain);

    let dir = tempfile::tempdir().unwrap();
    {
        let db = InfiniteDb::open_with(dir.path(), spilling()).unwrap();
        load(&db);
        db.wait_indexes().unwrap();
        let runs = std::fs::read_dir(dir.path().join("index_runs"))
            .unwrap()
            .count();
        assert!(runs > 0, "rows were spilled to runs");
        assert_eq!(answers(&db), want);
        let cut = db.seal(Duration::from_secs(30)).unwrap();
        let hub = NodeId::from_raw(12);
        let sealed = db.inner().incident_sealed(hub, None, None, &cut).unwrap();
        let live = db.inner().incident(hub, None, None);
        assert_eq!(sealed.len(), live.len());
    }
    // A reopen rebuilds the runs from the ledger and clears the old ones.
    let db = InfiniteDb::open_with(dir.path(), spilling()).unwrap();
    db.wait_indexes().unwrap();
    assert_eq!(answers(&db), want);
    drop(db);
    // Opening without a budget keeps every row in memory and clears the folder.
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert!(!dir.path().join("index_runs").exists());
    db.wait_indexes().unwrap();
    assert_eq!(answers(&db), want);
}
