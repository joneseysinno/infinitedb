//! Compressed blocks (D-050-63, claim format audit CF6): blocks stored as
//! LZ4-compressed 16 KiB pages. The claim bytes inside a page are the
//! canonical encoding, unchanged; only storage gets smaller.

use std::path::Path;

use infinite_db::format::{FORMAT_VERSION_V6, FORMAT_VERSION_V9, FORMAT_VERSION_V10, read_format};
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, RevisionId, SpaceId};

fn member(id: u128, round: u8) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("IfcRelContainedInSpatialStructure"),
    )
    .with_payload(format!("('{id:x}',#{round},$,$,(#12,#13),#7)").into_bytes())
}

fn ids(n: u128) -> impl Iterator<Item = u128> {
    (1..=n).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835) ^ i)
}

fn commit_all(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
}

fn options(compression: Option<bool>) -> OpenOptions {
    OpenOptions {
        block_compression: compression,
        ..OpenOptions::default()
    }
}

fn block_files(root: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for shard in std::fs::read_dir(root.join("shards")).unwrap() {
        let blocks = shard.unwrap().path().join("blocks");
        if let Ok(entries) = std::fs::read_dir(blocks) {
            for entry in entries {
                let path = entry.unwrap().path();
                if path.extension().is_some_and(|ext| ext == "blk") {
                    out.push(path);
                }
            }
        }
    }
    out.sort();
    out
}

fn magic(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap()[..8].to_vec()
}

fn block_bytes(root: &Path) -> u64 {
    block_files(root)
        .iter()
        .map(|path| std::fs::metadata(path).unwrap().len())
        .sum()
}

fn assert_all(db: &Database, n: u128, revisions: usize) {
    for id in ids(n) {
        let claims = db.claims_for(NodeId::from_raw(id));
        assert_eq!(claims.len(), revisions, "id {id:x}");
        assert_eq!(claims[0].payload(), member(id, 0).payload());
    }
}

fn load(root: &Path, compression: Option<bool>, n: u128) {
    let db = Database::open_with(root, options(compression)).unwrap();
    commit_all(&db, ids(n).map(|id| member(id, 0)).collect());
    db.seal().unwrap();
}

#[test]
fn a_new_database_compresses_and_reads_back_after_a_reopen() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    load(dir.path(), None, 3_000);
    assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V10));
    let files = block_files(dir.path());
    assert!(!files.is_empty());
    for file in &files {
        assert_eq!(magic(file), b"IDB_BLK7");
    }
    let db = Database::open(dir.path()).unwrap();
    assert!(db.quarantined_blocks().is_empty());
    assert_all(&db, 3_000, 1);
}

#[test]
fn compressed_blocks_are_smaller() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let packed = tempfile::tempdir().unwrap();
    let plain = tempfile::tempdir().unwrap();
    load(packed.path(), None, 3_000);
    load(plain.path(), Some(false), 3_000);
    let (packed, plain) = (block_bytes(packed.path()), block_bytes(plain.path()));
    assert!(
        packed * 10 < plain * 8,
        "compressed {packed} B is not 20% under plain {plain} B"
    );
}

#[test]
fn an_existing_plain_database_stays_plain_until_asked() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    load(dir.path(), Some(false), 1_000);
    assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V6));
    {
        // The default leaves an existing database as it is.
        let db = Database::open(dir.path()).unwrap();
        commit_all(&db, ids(1_000).map(|id| member(id, 1)).collect());
        db.seal().unwrap();
    }
    assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V6));
    for file in block_files(dir.path()) {
        assert_eq!(magic(&file), b"IDB_BLK6");
    }
    {
        let db = Database::open_with(dir.path(), options(Some(true))).unwrap();
        assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V9));
        commit_all(&db, ids(1_000).map(|id| member(id, 2)).collect());
        db.seal().unwrap();
    }
    let magics: Vec<Vec<u8>> = block_files(dir.path()).iter().map(|f| magic(f)).collect();
    assert!(magics.iter().any(|m| m == b"IDB_BLK6"), "old blocks stay");
    assert!(
        magics.iter().any(|m| m == b"IDB_BLK7"),
        "new blocks compress"
    );
    // Plain and compressed blocks read side by side.
    let db = Database::open(dir.path()).unwrap();
    assert!(db.quarantined_blocks().is_empty());
    assert_all(&db, 1_000, 3);
}

#[test]
fn evicted_compressed_pages_read_back_one_page_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    load(dir.path(), None, 3_000);
    let tiny = OpenOptions {
        block_cache_bytes: Some(1),
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), tiny).unwrap();
    assert_all(&db, 3_000, 1);
}

#[test]
fn a_damaged_compressed_page_quarantines_its_block() {
    let dir = tempfile::tempdir().unwrap();
    load(dir.path(), None, 3_000);
    let file = block_files(dir.path()).remove(0);
    let mut bytes = std::fs::read(&file).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xFF;
    std::fs::write(&file, bytes).unwrap();
    // With catalogues it is found when it is read: see saved_catalogue.rs.
    let reads_blocks = OpenOptions {
        saved_catalogue: false,
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), reads_blocks).unwrap();
    assert_eq!(db.quarantined_blocks().len(), 1);
}

#[test]
fn a_compressed_database_splits() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    load(dir.path(), None, 2_000);
    Database::split_shard(dir.path(), OpenOptions::default(), 3).unwrap();
    assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V10));
    for file in block_files(dir.path()) {
        assert_eq!(magic(&file), b"IDB_BLK7");
    }
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(db.routing().len(), 9);
    assert_all(&db, 2_000, 1);
}
