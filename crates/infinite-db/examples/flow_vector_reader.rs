//! Reader-side flow index. Run with `--features reader-sdk`.
//!
//! The index is rebuilt from claims at a sealed cut. Storage does not subscribe
//! this reader to the derivation bus.

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::reader_sdk::flows_at;
use infinite_db::sealed_cut::SealedCut;
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};

fn edge(id: u128, tail: u128, head: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("flow"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("n"), NodeId::from_raw(tail)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("n"), NodeId::from_raw(head)).with_polarity(Polarity::Head),
    ])
}

fn main() {
    let dir = std::env::temp_dir().join(format!("idb-flow-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("tempdir");
    let db = Database::open(&dir).expect("open");
    let session = db.open_session().expect("session");
    db.import_claims(&session, vec![edge(1, 10, 30), edge(2, 30, 12)])
        .expect("import");
    let durable = db.sync_session_wal(&session).expect("sync");
    db.commit_session_intent(&session, &durable)
        .expect("commit");
    let high = db
        .export_claims()
        .iter()
        .map(Claim::revision)
        .max()
        .expect("revision");
    let cut = SealedCut::at_ceiling(high);
    let visible: Vec<_> = db
        .export_claims()
        .into_iter()
        .filter(|claim| cut.admits(claim))
        .collect();
    let before = flows_at(&visible);
    db.drop_indexes().expect("drop");
    db.rebuild_indexes().expect("rebuild");
    let visible: Vec<_> = db
        .export_claims()
        .into_iter()
        .filter(|claim| cut.admits(claim))
        .collect();
    let after = flows_at(&visible);
    assert_eq!(before, after);
    println!("flow index matches the rebuild ({} edges)", after.len());
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
