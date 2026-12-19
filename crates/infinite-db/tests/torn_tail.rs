//! B3: a torn unsynced shard tail must not block open. The WAL still holds
//! every claim past the last checkpoint.

mod common;

use std::fs::OpenOptions;
use std::io::Write;

use infinite_db::write_queue::shard_index;
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions as DbOpenOptions, ReadView, SpaceId};

use common::crash::{capture_checkpointed, lose_unsynced};

fn member(id: u128, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        infinite_db::RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(payload)
}

fn shard_log(root: &std::path::Path, id: u128) -> std::path::PathBuf {
    let index = shard_index(NodeId::from_raw(id), 8);
    root.join("shards").join(format!("{index}.log"))
}

#[test]
#[ignore = "B3, fixed in phase 3"]
fn torn_unsynced_shard_tail_blocks_open() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        DbOpenOptions {
            checkpoint_commits: 0,
            ..DbOpenOptions::default()
        },
    )
    .unwrap();
    capture_checkpointed(dir.path());

    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(51, vec![7])).unwrap();
    db.commit(&session).unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    lose_unsynced(dir.path());

    let path = shard_log(dir.path(), 51);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .append(true)
        .open(&path)
        .unwrap();
    if file.metadata().unwrap().len() == 0 {
        file.write_all(b"IDB_SHRD").unwrap();
    }
    file.write_all(&[0x10, 0x00, 0x00, 0x00, 0x01, 0x02])
        .unwrap();
    file.flush().unwrap();

    let reopened = Database::open(dir.path()).expect("torn unsynced shard tail blocked open");
    assert_eq!(
        reopened
            .fetch_latest(NodeId::from_raw(51), ReadView::Live)
            .unwrap()
            .payload(),
        &[7]
    );
}
