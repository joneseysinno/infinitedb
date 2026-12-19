//! B3: a torn unsynced shard tail must not block open. The WAL still holds
//! every claim past the last checkpoint.

mod common;

use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};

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

fn open_db(path: &std::path::Path) -> Database {
    Database::open_with(
        path,
        DbOpenOptions {
            checkpoint_commits: 0,
            ..DbOpenOptions::default()
        },
    )
    .unwrap()
}

fn payload_of(db: &Database, id: u128) -> Vec<u8> {
    db.fetch_latest(NodeId::from_raw(id), ReadView::Live)
        .unwrap()
        .payload()
        .to_vec()
}

#[test]
fn torn_unsynced_shard_tail_blocks_open() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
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
    assert_eq!(payload_of(&reopened, 51), vec![7]);
}

#[test]
fn zero_filled_shard_tail_is_truncated_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(52, vec![9])).unwrap();
    db.commit(&session).unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    let path = shard_log(dir.path(), 52);
    let before = fs::metadata(&path).unwrap().len();
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&[0u8; 4096]).unwrap();
    file.flush().unwrap();
    drop(file);

    let reopened = Database::open(dir.path()).expect("zero-filled shard tail blocked open");
    assert_eq!(payload_of(&reopened, 52), vec![9]);
    let after = fs::metadata(&path).unwrap().len();
    assert!(
        after <= before,
        "zero-filled tail was not truncated: before {before}, after {after}"
    );
}

#[test]
fn corruption_below_checkpointed_length_fails_open() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(53, vec![3])).unwrap();
    db.commit(&session).unwrap();
    db.checkpoint().unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    let path = shard_log(dir.path(), 53);
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let len = file.metadata().unwrap().len();
    assert!(len > 12, "checkpointed shard is too short to corrupt");
    file.seek(SeekFrom::Start(12)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0xff;
    file.seek(SeekFrom::Start(12)).unwrap();
    file.write_all(&byte).unwrap();
    file.flush().unwrap();
    drop(file);

    let err = match Database::open(dir.path()) {
        Ok(_) => panic!("corrupt checkpointed shard opened"),
        Err(err) => err,
    };
    let text = err.to_string();
    assert!(
        text.contains("corrupt below its checkpointed length"),
        "unexpected open error: {text}"
    );
}

#[test]
fn directory_without_checkpoint_bin_still_opens() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(54, vec![1])).unwrap();
    db.commit(&session).unwrap();
    db.checkpoint().unwrap();
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    let checkpoint = dir.path().join("meta").join("checkpoint.bin");
    assert!(checkpoint.exists());
    fs::remove_file(&checkpoint).unwrap();

    let reopened = Database::open(dir.path()).expect("0.5.1-shaped directory failed to open");
    assert_eq!(payload_of(&reopened, 54), vec![1]);
}
