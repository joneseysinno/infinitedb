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
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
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

fn wal_path(root: &std::path::Path, session: u32) -> std::path::PathBuf {
    root.join("sessions").join(format!("{session}.wal"))
}

/// Three commits in one session, none checkpointed, then a power loss:
/// only the session WAL holds them.
fn three_commits_then_power_loss(root: &std::path::Path) -> u32 {
    let db = open_db(root);
    capture_checkpointed(root);
    let session = db.open_session().unwrap();
    for (id, payload) in [(61u128, 1u8), (62, 2), (63, 3)] {
        db.assert_claim(&session, member(id, vec![payload]))
            .unwrap();
        db.commit(&session).unwrap();
    }
    let sid = session.id().0;
    db.testing_skip_checkpoint();
    drop(session);
    drop(db);
    lose_unsynced(root);
    sid
}

fn set_committed_len(path: &std::path::Path, len: u64) {
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(8)).unwrap();
    file.write_all(&len.to_le_bytes()).unwrap();
}

// H4: the header and the frames share one fsync. A header that names bytes
// which never reached the disk used to quarantine the whole log, losing
// every commit since the last checkpoint.
#[test]
fn a_header_past_the_written_frames_keeps_every_earlier_commit() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    let sid = three_commits_then_power_loss(dir.path());
    let wal = wal_path(dir.path(), sid);
    // The next group's header landed; its frames did not (zeroed sector).
    let len = fs::metadata(&wal).unwrap().len();
    let mut file = OpenOptions::new().append(true).open(&wal).unwrap();
    file.write_all(&[0u8; 4096]).unwrap();
    drop(file);
    set_committed_len(&wal, len + 4096);

    let db = Database::open(dir.path()).unwrap();
    assert!(db.quarantined_session_wals().is_empty());
    assert!(
        db.torn_session_wals().contains_key(&sid),
        "torn tail is reported"
    );
    assert_eq!(payload_of(&db, 61), vec![1]);
    assert_eq!(payload_of(&db, 62), vec![2]);
    assert_eq!(payload_of(&db, 63), vec![3]);
    assert!(
        wal.with_extension("wal.torn").exists(),
        "the log as found is kept"
    );
}

#[test]
fn a_torn_last_frame_loses_only_that_commit() {
    let dir = tempfile::tempdir().unwrap();
    let sid = three_commits_then_power_loss(dir.path());
    let wal = wal_path(dir.path(), sid);
    let mut bytes = fs::read(&wal).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF; // the last frame's checksum
    fs::write(&wal, &bytes).unwrap();

    let db = Database::open(dir.path()).unwrap();
    assert!(db.quarantined_session_wals().is_empty());
    assert!(db.torn_session_wals().contains_key(&sid));
    assert_eq!(payload_of(&db, 61), vec![1]);
    assert_eq!(payload_of(&db, 62), vec![2]);
    assert!(
        db.fetch_latest(NodeId::from_raw(63), ReadView::Live)
            .is_none()
    );
    drop(db);
    // Recovery truncated the log; a second open has nothing torn to report.
    let db = Database::open(dir.path()).unwrap();
    assert!(db.torn_session_wals().is_empty());
    assert_eq!(payload_of(&db, 62), vec![2]);
}

#[test]
fn a_torn_length_field_does_not_allocate_its_value() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    let sid = three_commits_then_power_loss(dir.path());
    let wal = wal_path(dir.path(), sid);
    let len = fs::metadata(&wal).unwrap().len();
    let mut file = OpenOptions::new().append(true).open(&wal).unwrap();
    // A frame header claiming u64::MAX bytes, then nothing.
    file.write_all(&u64::MAX.to_le_bytes()).unwrap();
    file.write_all(&[0u8; 64]).unwrap();
    drop(file);
    set_committed_len(&wal, len + 72);
    let db = Database::open(dir.path()).unwrap();
    assert!(db.torn_session_wals().contains_key(&sid));
    assert_eq!(payload_of(&db, 63), vec![3]);
}
