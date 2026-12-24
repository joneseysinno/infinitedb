//! Splittable shards (D-050-48): routing.bin, zero-copy conversion, and
//! offline splits.

use infinite_db::format::{FORMAT_VERSION_V6, FORMAT_VERSION_V7, read_format};
use infinite_db::routing;
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, RevisionId, SpaceId};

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

/// Plain blocks, so the format markers these tests check stay 6 and 7.
/// `tests/block_compression.rs` splits a compressed database.
fn base(count: usize) -> OpenOptions {
    OpenOptions {
        shard_count: count,
        block_compression: Some(false),
        ..OpenOptions::default()
    }
}

/// Distinct ids with varied low bits. (Today's hash reads only the id's low
/// bits, so ids like `i * C ^ i`, whose two low bits are always zero, would
/// all land in one shard of four.)
fn ids(n: u128) -> impl Iterator<Item = u128> {
    (1..=n).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835))
}

/// Every id has `revisions` revisions and the live view agrees.
fn assert_all_present(db: &Database, n: u128, revisions: usize) {
    let view = db.live_view();
    for id in ids(n) {
        let history = view.history(NodeId::from_raw(id));
        assert_eq!(history.len(), revisions, "id {id:x} lost history");
    }
    assert_eq!(db.query(SpaceId(1)).len(), n as usize);
}

#[test]
fn an_unsplit_database_converts_without_moving_a_claim() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open_with(dir.path(), base(8)).unwrap();
        commit_all(&db, ids(800).map(|id| member(id, 1)).collect());
    }
    let marker = routing::path(dir.path());
    assert!(marker.exists(), "open records the router");
    // A database from before routing.bin: open converts it in place.
    std::fs::remove_file(&marker).unwrap();
    let db = Database::open_with(dir.path(), base(8)).unwrap();
    assert_all_present(&db, 800, 1);
    assert_eq!(db.routing().len(), 8);
    drop(db);
    assert!(marker.exists());
    // Unsplit, the database stays format 6, so a 6 build still opens it.
    assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V6));
}

#[test]
fn a_split_keeps_every_claim_and_its_history() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open_with(dir.path(), base(8)).unwrap();
        commit_all(&db, ids(2_000).map(|id| member(id, 1)).collect());
        // A second revision of every id, so history must move whole.
        commit_all(&db, ids(2_000).map(|id| member(id, 1)).collect());
        db.seal().unwrap();
        // Some claims stay in the tail, not in a block.
        commit_all(&db, (1..=50u128).map(|i| member(i << 100, 2)).collect());
    }
    let before = Database::open_with(dir.path(), base(8))
        .unwrap()
        .occupancy();
    let (low, high) = Database::split_shard(dir.path(), base(8), 3).unwrap();
    assert_eq!((low, high), (8, 9));
    assert_eq!(read_format(dir.path()).unwrap(), Some(FORMAT_VERSION_V7));
    assert!(!dir.path().join("shards").join("3.log").exists());
    assert!(!dir.path().join("shards").join("3").exists());

    let db = Database::open_with(dir.path(), base(8)).unwrap();
    assert_eq!(db.routing().len(), 9);
    assert_all_present(&db, 2_000, 2);
    assert_eq!(db.query(SpaceId(2)).len(), 50);
    let after = db.occupancy();
    // Positions follow shard ids: 0..=2, 4..=7, then 8 and 9.
    let untouched: Vec<usize> = (0..8).filter(|i| *i != 3).map(|i| before[i]).collect();
    let mut kept = after[..3].to_vec();
    kept.extend_from_slice(&after[3..7]);
    assert_eq!(kept, untouched, "shards outside the split did not change");
    assert_eq!(after[7] + after[8], before[3]);
    assert!(after[7] > 0 && after[8] > 0);

    // New writes route to the children and survive a reopen.
    commit_all(&db, ids(2_000).map(|id| member(id, 1)).collect());
    drop(db);
    let db = Database::open_with(dir.path(), base(8)).unwrap();
    assert_all_present(&db, 2_000, 3);
}

#[test]
fn leaves_can_sit_at_different_depths() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open_with(dir.path(), base(6)).unwrap();
        commit_all(&db, ids(3_000).map(|id| member(id, 1)).collect());
    }
    let (_, high) = Database::split_shard(dir.path(), base(6), 4).unwrap();
    let (a, b) = Database::split_shard(dir.path(), base(6), high).unwrap();
    Database::split_shard(dir.path(), base(6), 0).unwrap();
    let db = Database::open_with(dir.path(), base(6)).unwrap();
    assert_eq!(db.routing().len(), 9);
    assert!(db.routing().position(a).is_some() && db.routing().position(b).is_some());
    assert_all_present(&db, 3_000, 1);
    let total: usize = db.occupancy().iter().sum();
    assert_eq!(total, 3_000);
}

#[test]
fn a_split_that_crashed_before_its_commit_is_ignored_and_cleared() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open_with(dir.path(), base(4)).unwrap();
        commit_all(&db, ids(500).map(|id| member(id, 1)).collect());
        db.seal().unwrap();
    }
    // A crashed split leaves child files that routing.bin never named:
    // here, a copy of shard 1's blocks under the id 4.
    let shards = dir.path().join("shards");
    let from = shards.join("1").join("blocks");
    let to = shards.join("4").join("blocks");
    std::fs::create_dir_all(&to).unwrap();
    for entry in std::fs::read_dir(&from).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
    {
        let db = Database::open_with(dir.path(), base(4)).unwrap();
        assert_eq!(db.routing().len(), 4, "unnamed files are not shards");
        assert_all_present(&db, 500, 1);
    }
    // Open removes files the router does not name (D-050-53).
    assert!(
        !shards.join("4").exists(),
        "open clears a crashed split's child"
    );
    let (low, high) = Database::split_shard(dir.path(), base(4), 2).unwrap();
    assert!(low >= 4 && high > low);
    let db = Database::open_with(dir.path(), base(4)).unwrap();
    assert_all_present(&db, 500, 1);
}

#[test]
fn the_base_count_is_still_checked_after_a_split() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open_with(dir.path(), base(4)).unwrap();
        commit_all(&db, ids(100).map(|id| member(id, 1)).collect());
    }
    Database::split_shard(dir.path(), base(4), 0).unwrap();
    assert!(Database::open_with(dir.path(), base(5)).is_err());
    assert!(
        Database::split_shard(dir.path(), base(4), 0).is_err(),
        "0 is no longer a leaf"
    );
    let db = Database::open_with(dir.path(), base(4)).unwrap();
    assert_eq!(db.routing().len(), 5);
}
