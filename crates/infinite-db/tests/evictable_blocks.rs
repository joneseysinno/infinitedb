//! Sealed blocks leave memory once durable, and every read still answers
//! the same (D-050-51).
//!
//! The same directory is read with every block decoded in memory
//! (`block_cache_bytes: None`) and with a zero budget, where each read of a
//! sealed block decodes its file again. The answers must match exactly. A
//! view loaded before a compaction keeps reading the blocks compaction
//! deleted, and a block file removed behind the database's back stops the
//! read instead of reporting its claims as absent.

use std::path::Path;
use std::time::Duration;

use infinite_db::catalog::CompactionPolicy;
use infinite_db::io_thread::IoThreadConfig;
use infinite_db::{
    Claim, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId, TagId, TagSet,
    VersionVector,
};

const N: u128 = 600;
const SCOPE: SpaceId = SpaceId(3);

fn options(budget: Option<u64>) -> OpenOptions {
    OpenOptions {
        shard_count: 2,
        io: IoThreadConfig {
            hot_segment_seal_threshold: 50,
            ..IoThreadConfig::default()
        },
        block_cache_bytes: budget,
        ..OpenOptions::default()
    }
}

fn claim(id: u128, round: u8) -> Claim {
    let mut tags = TagSet::new();
    tags.insert(TagId(1), id as u64);
    tags.insert(TagId(2), (id % 5) as u64);
    let kind = if id % 3 == 0 { "beam" } else { "wall" };
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SCOPE,
        Kind::new(kind),
    )
    .with_tags(tags)
    .with_payload(vec![round, id as u8])
}

/// Three rounds: every id, then a rewrite of every fourth, then a
/// tombstone on every seventh. Small seal limits make many blocks.
fn write(db: &InfiniteDb) {
    for chunk in (1..=N).collect::<Vec<_>>().chunks(40) {
        let session = db.open_session().unwrap();
        for id in chunk {
            db.assert_claim(&session, claim(*id, 1)).unwrap();
        }
        db.commit(&session).unwrap();
    }
    let session = db.open_session().unwrap();
    for id in (1..=N).filter(|id| id % 4 == 0) {
        db.assert_claim(&session, claim(id, 2)).unwrap();
    }
    db.commit(&session).unwrap();
    let session = db.open_session().unwrap();
    for id in (1..=N).filter(|id| id % 7 == 0) {
        let kind = if id % 3 == 0 { "beam" } else { "wall" };
        db.tombstone(&session, NodeId::from_raw(id), SCOPE, Kind::new(kind))
            .unwrap();
    }
    db.commit(&session).unwrap();
    db.inner().seal().unwrap();
}

fn show(claims: &[Claim]) -> Vec<String> {
    claims.iter().map(|claim| format!("{claim:?}")).collect()
}

/// Every read path, rendered so two opens can be compared exactly.
fn answers(db: &InfiniteDb) -> Vec<String> {
    db.wait_indexes().unwrap();
    let cut = db.seal(Duration::from_secs(10)).unwrap();
    let mut out = Vec::new();
    for raw in 1..=N + 2 {
        let id = NodeId::from_raw(raw);
        for view in [ReadView::Live, ReadView::Sealed(&cut)] {
            out.push(format!("fetch {raw}: {:?}", show(&db.fetch(id, view))));
            out.push(format!("latest {raw}: {:?}", db.fetch_latest(id, view)));
            out.push(format!("history {raw}: {:?}", show(&db.history(id, view))));
            out.push(format!("presence {raw}: {:?}", db.presence_in(id, view)));
            out.push(format!(
                "counts {raw}: {} {}",
                db.revision_count(id, view, false),
                db.revision_count(id, view, true)
            ));
        }
    }
    out.push(format!("query: {:?}", show(&db.inner().query(SCOPE))));
    out.push(format!(
        "query_cut: {:?}",
        show(&db.inner().query_cut(&cut))
    ));
    for view in [ReadView::Live, ReadView::Sealed(&cut)] {
        let beam = Kind::new("beam");
        out.push(format!(
            "live_ids: {:?}",
            db.live_ids(SCOPE, Some(&beam), view)
        ));
        for value in 0..5 {
            out.push(format!(
                "tag {value}: {:?}",
                db.find_by_tag(SCOPE, None, TagId(2), value, view)
            ));
        }
        out.push(format!(
            "tag unique: {:?}",
            db.find_by_tag(SCOPE, None, TagId(1), 12, view)
        ));
    }
    let mut feed = db.subscribe(&VersionVector::default()).unwrap();
    let all = feed.next_chunk(usize::MAX);
    let rewrites = (1..=N).filter(|id| id % 4 == 0).count();
    let tombstones = (1..=N).filter(|id| id % 7 == 0).count();
    assert_eq!(
        all.len(),
        N as usize + rewrites + tombstones,
        "the feed names every claim"
    );
    assert_eq!(
        db.inner().query(SCOPE).len(),
        N as usize - tombstones,
        "query sees every live id"
    );
    out.push(format!("feed: {:?}", show(&all)));
    let (snapshot, _) = db.bootstrap(&cut).unwrap();
    out.push(format!("bootstrap: {:?}", show(&snapshot)));
    out
}

fn block_files(root: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for shard in std::fs::read_dir(root.join("shards")).unwrap() {
        let blocks = shard.unwrap().path().join("blocks");
        if let Ok(entries) = std::fs::read_dir(&blocks) {
            for entry in entries {
                out.push(entry.unwrap().path());
            }
        }
    }
    out.sort();
    out
}

#[test]
fn evicted_blocks_answer_every_read_like_resident_ones() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = InfiniteDb::open_with(dir.path(), options(Some(0))).unwrap();
        write(&db);
        let stats = db.inner().block_cache_stats();
        assert_eq!(stats.resident_pages, 0, "a zero budget keeps nothing");
        assert!(
            block_files(dir.path()).len() >= 10,
            "small seal limits make many blocks"
        );
    }
    let resident = {
        // Saved catalogues bring a budget of their own.
        let resident = OpenOptions {
            saved_catalogue: false,
            ..options(None)
        };
        let db = InfiniteDb::open_with(dir.path(), resident).unwrap();
        let stats = db.inner().block_cache_stats();
        assert_eq!(stats.budget_bytes, None);
        assert!(stats.resident_bytes > 0, "unbounded counts pinned bytes");
        answers(&db)
    };
    let db = InfiniteDb::open_with(dir.path(), options(Some(0))).unwrap();
    let evicted = answers(&db);
    let stats = db.inner().block_cache_stats();
    assert!(stats.misses > 0, "reads decoded evicted blocks: {stats:?}");
    assert_eq!(stats.resident_bytes, 0);
    assert_eq!(resident.len(), evicted.len());
    for (left, right) in resident.iter().zip(&evicted) {
        assert_eq!(left, right);
    }
    drop(db);
    // A budget that holds a few blocks answers the same, with hits.
    let db = InfiniteDb::open_with(dir.path(), options(Some(64 * 1024))).unwrap();
    assert_eq!(answers(&db), resident);
    let stats = db.inner().block_cache_stats();
    assert!(stats.hits > 0 && stats.evictions > 0, "{stats:?}");
    assert!(stats.resident_bytes <= 64 * 1024, "{stats:?}");
}

#[test]
fn a_view_held_across_compaction_keeps_reading_the_blocks_it_named() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), options(Some(0))).unwrap();
    write(&db);
    let before = block_files(dir.path());
    let held = db.inner().live_view();
    let ids: Vec<NodeId> = (1..=N).map(NodeId::from_raw).collect();
    let seen: Vec<_> = ids.iter().map(|id| show(&held.fetch(*id))).collect();
    db.inner().compact(CompactionPolicy::KeepAll).unwrap();
    let after = block_files(dir.path());
    assert!(
        before.iter().all(|path| !after.contains(path)),
        "compaction replaced every block file"
    );
    assert!(after.len() > 1, "compaction cuts blocks at the seal limit");
    for (id, expected) in ids.iter().zip(&seen) {
        assert_eq!(&show(&held.fetch(*id)), expected, "held view, {id:?}");
        assert_eq!(
            &show(&db.fetch(*id, ReadView::Live)),
            expected,
            "after compaction, {id:?}"
        );
    }
    drop(held);
    drop(db);
    let db = InfiniteDb::open_with(dir.path(), options(Some(0))).unwrap();
    for (id, expected) in ids.iter().zip(&seen) {
        assert_eq!(&show(&db.fetch(*id, ReadView::Live)), expected);
    }
}

#[test]
#[should_panic(expected = "could not be read back after eviction")]
fn a_block_file_removed_behind_the_database_stops_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), options(Some(0))).unwrap();
    write(&db);
    for path in block_files(dir.path()) {
        std::fs::remove_file(path).unwrap();
    }
    // Absent would be a lie: the claims are durable, the file is gone.
    let _ = db.fetch(NodeId::from_raw(1), ReadView::Live);
}

#[test]
#[should_panic(expected = "could not be read back after eviction")]
fn a_page_changed_on_disk_fails_its_checksum() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), options(Some(0))).unwrap();
    write(&db);
    for path in block_files(dir.path()) {
        let mut bytes = std::fs::read(&path).unwrap();
        // Past the header and id list, inside the claim records.
        let at = bytes.len() - 60;
        bytes[at] ^= 0xFF;
        std::fs::write(&path, bytes).unwrap();
    }
    for raw in 1..=N {
        let _ = db.fetch(NodeId::from_raw(raw), ReadView::Live);
    }
}
