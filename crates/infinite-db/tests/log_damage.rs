//! A failed seal loses nothing (D-050-74), and a damaged tail log is
//! reported, not read (D-050-76).

use std::path::{Path, PathBuf};

use infinite_db::format::{FORMAT_VERSION_V6, FORMAT_VERSION_V10, read_format};
use infinite_db::{
    Claim, Database, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId, snapshot_store,
};

const COUNT: u128 = 40;

fn member(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![id as u8; 50])
}

fn options() -> OpenOptions {
    OpenOptions {
        shard_count: 1,
        ..OpenOptions::default()
    }
}

fn plain() -> OpenOptions {
    OpenOptions {
        block_compression: Some(false),
        ..options()
    }
}

fn write(db: &Database, ids: std::ops::Range<u128>) {
    let session = db.open_session().unwrap();
    for id in ids {
        db.assert_claim(&session, member(id)).unwrap();
        db.commit(&session).unwrap();
    }
}

/// Ids in `0..COUNT` that read back as they were written.
fn whole(db: &Database) -> usize {
    (0..COUNT)
        .filter(|id| {
            db.fetch_latest(NodeId::from_raw(*id), ReadView::Live)
                .is_some_and(|claim| claim.payload() == member(*id).payload())
        })
        .count()
}

fn tail(root: &Path) -> PathBuf {
    root.join("shards").join("0.log")
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn a_seal_that_cannot_write_its_block_keeps_every_claim() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options()).unwrap();
    write(&db, 0..20);
    // Nothing can be written where the shard's blocks go.
    let blocks = dir.path().join("shards").join("0");
    std::fs::write(&blocks, b"in the way").unwrap();
    assert!(db.seal().is_err());
    // The program carries on, and there is room again later.
    write(&db, 20..30);
    std::fs::remove_file(&blocks).unwrap();
    write(&db, 30..COUNT);
    db.seal().unwrap();
    assert_eq!(whole(&db), COUNT as usize);
    drop(db);
    let db = Database::open_with(dir.path(), options()).unwrap();
    assert_eq!(whole(&db), COUNT as usize);
}

#[test]
fn a_flipped_bit_is_never_read_as_data() {
    let good = tempfile::tempdir().unwrap();
    let db = Database::open_with(good.path(), options()).unwrap();
    write(&db, 0..COUNT);
    drop(db);
    let bytes = std::fs::read(tail(good.path())).unwrap();
    for at in (0..bytes.len()).step_by(97) {
        let work = tempfile::tempdir().unwrap();
        copy(good.path(), work.path());
        let mut bad = bytes.clone();
        bad[at] ^= 1 << (at % 8);
        std::fs::write(tail(work.path()), bad).unwrap();
        let said = Database::open_with(work.path(), options()).map(drop);
        assert!(said.is_err(), "byte {at}");
    }
}

#[test]
fn damage_a_checkpoint_does_not_cover_yet_is_replayed() {
    let good = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        good.path(),
        OpenOptions {
            checkpoint_commits: 0,
            ..options()
        },
    )
    .unwrap();
    write(&db, 0..COUNT);
    // What a killed process leaves behind.
    let killed = tempfile::tempdir().unwrap();
    copy(good.path(), killed.path());
    let mut bytes = std::fs::read(tail(killed.path())).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    std::fs::write(tail(killed.path()), bytes).unwrap();
    let db = Database::open_with(killed.path(), options()).unwrap();
    assert_eq!(whole(&db), COUNT as usize);
}

#[test]
fn repair_keeps_what_is_readable_and_says_what_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options()).unwrap();
    write(&db, 0..COUNT);
    drop(db);
    assert_eq!(
        Database::repair_shard_logs_with(dir.path(), options().encryption.as_ref()).unwrap(),
        []
    );
    let mut bytes = std::fs::read(tail(dir.path())).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    std::fs::write(tail(dir.path()), &bytes).unwrap();
    let Err(refused) = Database::open_with(dir.path(), options()) else {
        panic!("opened a damaged ledger");
    };
    assert!(
        refused.to_string().contains("repair_shard_logs"),
        "{refused}"
    );

    let repairs =
        Database::repair_shard_logs_with(dir.path(), options().encryption.as_ref()).unwrap();
    assert_eq!(repairs.len(), 1);
    assert_eq!((repairs[0].shard, repairs[0].kept), (0, COUNT as usize - 1));
    assert!(repairs[0].lost[0].contains(&(middle as u64)));
    assert_eq!(std::fs::read(&repairs[0].damaged_copy).unwrap(), bytes);
    let db = Database::open_with(dir.path(), options()).unwrap();
    assert_eq!(whole(&db), COUNT as usize - 1);
    write(&db, 0..COUNT);
    drop(db);
    let db = Database::open_with(dir.path(), options()).unwrap();
    assert_eq!(whole(&db), COUNT as usize);
}

#[test]
fn an_existing_ledger_gets_checksums_when_asked() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), plain()).unwrap();
    write(&db, 0..20);
    let snapshot = db.capture_snapshot([SpaceId(1)].into()).unwrap();
    let branch = db.fork_branch("draft", [SpaceId(1)].into()).unwrap();
    drop(db);

    // Not by itself: an older build can still open it.
    let db = Database::open_with(dir.path(), options()).unwrap();
    write(&db, 20..30);
    drop(db);
    assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V6));
    assert!(
        std::fs::read(tail(dir.path()))
            .unwrap()
            .starts_with(b"IDB_SHRD")
    );

    // Stopped after the marker and before any file was rewritten.
    std::fs::write(dir.path().join("meta/checksums.pending"), b"").unwrap();
    std::fs::write(
        dir.path().join("meta/format_version.bin"),
        FORMAT_VERSION_V10.to_le_bytes(),
    )
    .unwrap();
    let db = Database::open_with(dir.path(), options()).unwrap();
    assert_eq!(whole(&db), 30);
    write(&db, 30..COUNT);
    drop(db);
    assert!(!dir.path().join("meta/checksums.pending").exists());
    assert!(
        std::fs::read(tail(dir.path()))
            .unwrap()
            .starts_with(b"IDB_TLOG")
    );
    let db = Database::open_with(dir.path(), options()).unwrap();
    assert_eq!(whole(&db), COUNT as usize);
    assert!(db.branches().iter().any(|found| found.id == branch));
    assert_eq!(
        snapshot_store::load_snapshot(dir.path(), snapshot.id).unwrap(),
        snapshot
    );
}

#[test]
fn log_checksums_moves_an_existing_ledger_to_format_10() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), plain()).unwrap();
    write(&db, 0..COUNT);
    drop(db);
    let asked = OpenOptions {
        log_checksums: Some(true),
        ..options()
    };
    let db = Database::open_with(dir.path(), asked).unwrap();
    assert_eq!(whole(&db), COUNT as usize);
    assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V10));
}

#[test]
fn a_damaged_state_file_is_refused() {
    let good = tempfile::tempdir().unwrap();
    let db = Database::open_with(good.path(), options()).unwrap();
    write(&db, 0..3);
    db.fork_branch("draft", [SpaceId(1)].into()).unwrap();
    drop(db);
    for name in ["branches/registry.bin", "counters.bin"] {
        let bytes = std::fs::read(good.path().join(name)).unwrap();
        for bit in 0..bytes.len() * 8 {
            let mut bad = bytes.clone();
            bad[bit / 8] ^= 1 << (bit % 8);
            std::fs::write(good.path().join(name), bad).unwrap();
            assert!(
                Database::open_with(good.path(), options()).is_err(),
                "{name} bit {bit}"
            );
        }
        std::fs::write(good.path().join(name), bytes).unwrap();
    }
    assert!(Database::open_with(good.path(), options()).is_ok());
}
