//! Open a database, assert one claim, and read it back.

use infinite_db::{Claim, InfiniteDb, Kind, NodeId, ReadView, RevisionId, SpaceId};

fn main() {
    let dir = std::env::temp_dir().join(format!("idb-quickstart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");
    let db = InfiniteDb::open(&dir).expect("open");
    let session = db.open_session().expect("session");
    let revision = db
        .assert_claim(
            &session,
            Claim::new(
                NodeId::from_raw(1),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("member"),
            )
            .with_payload(b"hello".to_vec()),
        )
        .expect("assert");
    db.commit(&session).expect("commit");
    let found = db.fetch(NodeId::from_raw(1), ReadView::Live);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].revision(), revision);
    println!("committed {revision} and read it back");
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
