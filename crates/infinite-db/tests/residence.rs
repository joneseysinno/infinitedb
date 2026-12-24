//! Residence: shard balance, seals, the id index, snapshots, and format V6.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use infinite_db::catalog::CompactionPolicy;
use infinite_db::format::{FORMAT_VERSION_V4, FORMAT_VERSION_V5};
use infinite_db::io_thread::IoThreadConfig;
use infinite_db::{
    Claim, Database, EngineError, Kind, NodeId, OpenOptions, RevisionId, SpaceId, StorageError,
};

fn member(id: u128, scope: u64) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(scope),
        Kind::new("member"),
    )
}

fn commit_all(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
}

#[test]
fn clustered_ids_spread_evenly_across_hash_shards() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        shard_count: 8,
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), options).unwrap();
    let claims: Vec<_> = (0..800u128).map(|id| member(id, 1)).collect();
    commit_all(&db, claims);
    let counts = db.occupancy();
    assert_eq!(counts.len(), 8);
    assert!(counts.iter().all(|count| *count == 100), "{counts:?}");
}

#[test]
fn readers_load_the_published_view_while_seals_run() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        shard_count: 4,
        io: IoThreadConfig {
            hot_segment_seal_threshold: 1,
            ..IoThreadConfig::default()
        },
        ..OpenOptions::default()
    };
    let db = Arc::new(Database::open_with(dir.path(), options).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let reads = Arc::clone(&reads);
        readers.push(thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let _ = db.query(SpaceId(1));
                reads.fetch_add(1, Ordering::Relaxed);
                thread::yield_now();
            }
        }));
    }
    commit_all(&db, (0..24u128).map(|id| member(id, 1)).collect());
    db.seal().unwrap();
    thread::sleep(Duration::from_millis(20));
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().unwrap();
    }
    assert!(reads.load(Ordering::Relaxed) > 0);
    assert_eq!(db.query(SpaceId(1)).len(), 24);
}

#[test]
fn id_lookup_matches_a_scan_after_seal_compaction_reopen_and_merge() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    commit_all(&db, (0..20u128).map(|id| member(id, 1)).collect());
    db.seal().unwrap();
    assert_lookup(&db);
    db.compact(CompactionPolicy::KeepAll).unwrap();
    assert_lookup(&db);
    drop(db);

    let db = Database::open(dir.path()).unwrap();
    assert_lookup(&db);
    db.merge_claims(vec![
        Claim::new(
            NodeId::from_raw(3),
            RevisionId::legacy(50),
            SpaceId(1),
            Kind::new("member"),
        )
        .with_payload(vec![9]),
    ])
    .unwrap();
    assert_lookup(&db);
    let found = db.claims_for(NodeId::from_raw(3));
    assert!(
        found
            .iter()
            .any(|claim| claim.revision() == RevisionId::legacy(50))
    );
}

fn assert_lookup(db: &Database) {
    let all = db.export_claims();
    for claim in &all {
        let via_index = db.claims_for(claim.id());
        let via_scan: Vec<_> = all
            .iter()
            .filter(|other| other.id() == claim.id())
            .cloned()
            .collect();
        assert_eq!(via_index.len(), via_scan.len());
    }
}

#[test]
fn a_snapshot_answers_the_same_after_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    commit_all(&db, vec![member(1, 1), member(2, 1)]);
    let snapshot = db.capture_snapshot(BTreeSet::from([SpaceId(1)])).unwrap();
    let before = db.query_snapshot(&snapshot, SpaceId(1));
    commit_all(&db, vec![member(3, 1)]);
    db.compact(CompactionPolicy::KeepAll).unwrap();
    let after = db.query_snapshot(&snapshot, SpaceId(1));
    assert_eq!(before.len(), 2);
    assert_eq!(encode_all(&before), encode_all(&after));
    assert_eq!(db.query(SpaceId(1)).len(), 3);
    let id = snapshot.id;
    drop(db);

    let db = Database::open(dir.path()).unwrap();
    let loaded = db.open_snapshot(id).unwrap();
    assert_eq!(
        encode_all(&before),
        encode_all(&db.query_snapshot(&loaded, SpaceId(1)))
    );
}

#[test]
fn opening_a_v4_or_v5_directory_writes_nothing() {
    for version in [FORMAT_VERSION_V4, FORMAT_VERSION_V5] {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("meta");
        std::fs::create_dir_all(&meta).unwrap();
        std::fs::write(meta.join("format_version.bin"), version.to_le_bytes()).unwrap();
        let before = fingerprint(dir.path());
        let opened = Database::open(dir.path());
        let err = match opened {
            Err(err) => err,
            Ok(_) => panic!("a v4 or v5 directory must not open"),
        };
        match err {
            EngineError::Storage(StorageError::UnsupportedFormat { found, supported }) => {
                assert_eq!(found, version);
                assert_eq!(supported, infinite_db::format::FORMAT_VERSION_V11);
            }
            other => panic!("unexpected error: {other}"),
        }
        assert_eq!(before, fingerprint(dir.path()));
    }
}

fn encode_all(claims: &[Claim]) -> Vec<u8> {
    claims
        .iter()
        .flat_map(infinite_db::claim_codec::encode_claim)
        .collect()
}

fn fingerprint(root: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    walk(root, root, &mut out);
    out.sort();
    out
}

fn walk(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<(String, Vec<u8>)>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_dir() {
            walk(root, &path, out);
        } else {
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            out.push((rel, std::fs::read(&path).unwrap()));
        }
    }
}

fn with_shards(shard_count: usize) -> OpenOptions {
    OpenOptions {
        shard_count,
        ..OpenOptions::default()
    }
}

fn shard_mismatch(opened: Result<Database, EngineError>) -> (usize, usize) {
    match opened {
        Err(EngineError::Storage(StorageError::ShardCountMismatch { stored, requested })) => {
            (stored, requested)
        }
        Err(other) => panic!("unexpected error: {other}"),
        Ok(_) => panic!("a different shard count must not open"),
    }
}

// H1: ids route by `hash % shard_count`, so a reopen with another count
// used to hide half the claims without an error.
#[test]
fn reopening_with_another_shard_count_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open_with(dir.path(), with_shards(8)).unwrap();
        commit_all(&db, (0..100u128).map(|id| member(id, 1)).collect());
    }
    assert_eq!(
        shard_mismatch(Database::open_with(dir.path(), with_shards(4))),
        (8, 4)
    );
    assert_eq!(
        shard_mismatch(Database::open_with(dir.path(), with_shards(16))),
        (8, 16)
    );
    let db = Database::open_with(dir.path(), with_shards(8)).unwrap();
    assert_eq!(db.query(SpaceId(1)).len(), 100);
}

#[test]
fn a_database_without_a_recorded_shard_count_is_checked_against_its_files() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open_with(dir.path(), with_shards(8)).unwrap();
        commit_all(&db, (0..100u128).map(|id| member(id, 1)).collect());
    }
    // A database written before the count was recorded.
    let marker = dir.path().join("meta").join("shard_count.bin");
    std::fs::remove_file(&marker).unwrap();
    assert_eq!(
        shard_mismatch(Database::open_with(dir.path(), with_shards(4))),
        (8, 4)
    );
    assert!(!marker.exists(), "a refused open records nothing");
    let db = Database::open_with(dir.path(), with_shards(8)).unwrap();
    assert_eq!(db.query(SpaceId(1)).len(), 100);
    drop(db);
    assert_eq!(std::fs::read(&marker).unwrap(), 8u32.to_le_bytes());
}

#[test]
fn a_new_database_records_its_shard_count() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    drop(Database::open_with(dir.path(), with_shards(3)).unwrap());
    assert_eq!(
        infinite_db::format::read_shard_count(dir.path()).unwrap(),
        Some(3)
    );
    drop(Database::open_with(dir.path(), with_shards(3)).unwrap());
}

fn block_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.join("shards")];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "blk") {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

fn sealed_db(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let db = Database::open_with(root, with_shards(2)).unwrap();
    commit_all(&db, (0..40u128).map(|id| member(id, 1)).collect());
    db.seal().unwrap();
    drop(db);
    let blocks = block_files(root);
    assert_eq!(blocks.len(), 2, "one block per shard");
    blocks
}

/// With catalogues, damage in a block is found when it is read, not at the
/// open: see saved_catalogue.rs.
fn reading_blocks() -> OpenOptions {
    OpenOptions {
        saved_catalogue: false,
        ..with_shards(2)
    }
}

// M6: one bad block used to fail all of open through `?`.
#[test]
fn a_block_with_a_bad_checksum_is_quarantined_and_the_rest_opens() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = sealed_db(dir.path());
    let mut bytes = std::fs::read(&blocks[0]).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x40;
    std::fs::write(&blocks[0], &bytes).unwrap();

    let db = Database::open_with(dir.path(), reading_blocks()).unwrap();
    let quarantined = db.quarantined_blocks().to_vec();
    assert_eq!(quarantined.len(), 1, "{quarantined:?}");
    let visible = db.query(SpaceId(1)).len();
    assert!(
        visible > 0 && visible < 40,
        "the other shard still reads: {visible}"
    );
    // New blocks are numbered past the quarantined file, which stays as found.
    commit_all(&db, (100..140u128).map(|id| member(id, 1)).collect());
    db.seal().unwrap();
    assert_eq!(std::fs::read(&blocks[0]).unwrap(), bytes);
}

#[test]
fn a_block_count_past_its_bytes_does_not_allocate_it() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = sealed_db(dir.path());
    let mut bytes = std::fs::read(&blocks[0]).unwrap();
    // The id count sits after magic (8), shard (2), and block number (8).
    bytes[18..22].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(&blocks[0], &bytes).unwrap();
    let db = Database::open_with(dir.path(), reading_blocks()).unwrap();
    assert_eq!(db.quarantined_blocks().len(), 1);
}

#[test]
fn a_block_without_the_checksum_trailer_still_reads() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    let blocks = sealed_db(dir.path());
    for block in &blocks {
        let bytes = std::fs::read(block).unwrap();
        // Blocks from before the trailer end after the last claim.
        std::fs::write(block, &bytes[..bytes.len() - 40]).unwrap();
    }
    let db = Database::open_with(dir.path(), with_shards(2)).unwrap();
    assert!(db.quarantined_blocks().is_empty());
    assert_eq!(db.query(SpaceId(1)).len(), 40);
}

#[test]
fn a_shard_tail_length_past_the_file_is_a_torn_tail() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open_with(dir.path(), with_shards(1)).unwrap();
        commit_all(&db, (0..5u128).map(|id| member(id, 1)).collect());
    }
    let tail = dir.path().join("shards").join("0.log");
    let mut bytes = std::fs::read(&tail).unwrap();
    bytes.extend_from_slice(&u32::MAX.to_le_bytes());
    bytes.extend_from_slice(&[7u8; 16]);
    std::fs::write(&tail, &bytes).unwrap();
    let db = Database::open_with(dir.path(), with_shards(1)).unwrap();
    assert_eq!(db.query(SpaceId(1)).len(), 5);
}
