//! D-050-53: a shard splits while the database stays open.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, ReadView, SpaceId};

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

fn id(i: u128) -> u128 {
    i.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835)
}

fn options() -> OpenOptions {
    let mut options = OpenOptions {
        shard_count: 2,
        checkpoint_commits: 0,
        ..OpenOptions::default()
    };
    // Small seals, so the parent has blocks and a tail when it splits.
    options.io.hot_segment_seal_threshold = 16;
    options
}

fn write(db: &Database, range: std::ops::Range<u128>, payload: u8) {
    let session = db.open_session().unwrap();
    write_in(db, &session, range, payload);
}

fn write_in(
    db: &Database,
    session: &infinite_db::WriteSession,
    range: std::ops::Range<u128>,
    payload: u8,
) {
    for chunk in range.collect::<Vec<_>>().chunks(5) {
        db.import_claims(
            session,
            chunk
                .iter()
                .map(|i| member(id(*i), vec![payload]))
                .collect(),
        )
        .unwrap();
        db.commit(session).unwrap();
    }
}

fn latest(db: &Database, i: u128) -> Option<Vec<u8>> {
    db.fetch_latest(NodeId::from_raw(id(i)), ReadView::Live)
        .map(|claim| claim.payload().to_vec())
}

#[test]
fn a_split_keeps_every_claim_and_takes_new_ones() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options()).unwrap();
    write(&db, 0..200, 1);
    let before = db.occupancy();
    let parent = db.routing().leaves()[0].shard;
    let view = db.live_view();

    let (low, high) = db.split_live(parent).unwrap();

    let router = db.routing();
    assert_eq!(router.len(), 3);
    assert!(router.position(parent).is_none());
    assert!(router.position(low).is_some() && router.position(high).is_some());
    let after = db.occupancy();
    assert_eq!(after.iter().sum::<usize>(), before.iter().sum::<usize>());
    for i in 0..200 {
        assert_eq!(latest(&db, i), Some(vec![1]), "claim {i} after the split");
    }
    // A view taken before the split still reads the parent.
    for i in 0..200 {
        assert!(view.fetch_latest(NodeId::from_raw(id(i))).is_some());
    }
    // New revisions land in the children, and history is whole.
    write(&db, 0..200, 2);
    for i in 0..200 {
        assert_eq!(latest(&db, i), Some(vec![2]));
        assert_eq!(
            db.revision_count(NodeId::from_raw(id(i)), ReadView::Live, false),
            2
        );
    }
    assert_eq!(db.query(SpaceId(1)).len(), 200);
    drop(view);
    drop(db);

    let db = Database::open_with(dir.path(), options()).unwrap();
    assert_eq!(db.routing().len(), 3);
    for i in 0..200 {
        assert_eq!(latest(&db, i), Some(vec![2]), "claim {i} after reopen");
    }
    assert_eq!(db.query(SpaceId(1)).len(), 200);
    // The parent's files are gone.
    let shards = dir.path().join("shards");
    assert!(!shards.join(format!("{parent}.log")).exists());
    assert!(!shards.join(parent.to_string()).exists());
}

#[test]
fn commits_running_through_a_split_all_survive() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open_with(dir.path(), options()).unwrap());
    write(&db, 0..300, 1);
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3u128)
        .map(|lane| {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let session = db.open_session().unwrap();
                let mut written = Vec::new();
                let mut i = 0u128;
                while !stop.load(Ordering::SeqCst) || i < 50 {
                    let n = 10_000 + lane * 100_000 + i;
                    db.import_claims(&session, vec![member(id(n), vec![3])])
                        .unwrap();
                    db.commit(&session).unwrap();
                    written.push(n);
                    i += 1;
                }
                written
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(20));
    let first = db.routing().leaves()[0].shard;
    let (low, _) = db.split_live(first).unwrap();
    db.split_live(low).unwrap();
    std::thread::sleep(Duration::from_millis(20));
    stop.store(true, Ordering::SeqCst);
    let written: Vec<u128> = writers
        .into_iter()
        .flat_map(|w| w.join().unwrap())
        .collect();
    assert_eq!(db.routing().len(), 4);
    for n in &written {
        assert_eq!(
            latest(&db, *n),
            Some(vec![3]),
            "claim {n} written during a split"
        );
    }
    let total = 300 + written.len();
    assert_eq!(db.query(SpaceId(1)).len(), total);
    drop(db);
    let db = Database::open_with(dir.path(), options()).unwrap();
    assert_eq!(db.query(SpaceId(1)).len(), total, "after reopen");
}

#[test]
fn a_crash_right_after_a_split_recovers_from_the_logs() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options()).unwrap();
    write(&db, 0..100, 1);
    db.checkpoint().unwrap();
    capture_checkpointed(dir.path());
    // Unsealed, unchecked claims, then a split whose own checkpoint is
    // skipped, then more commits; then the process dies.
    write(&db, 100..140, 1);
    db.testing_skip_checkpoint();
    let parent = db.routing().leaves()[1].shard;
    db.split_live(parent).unwrap();
    write(&db, 140..170, 1);
    std::mem::forget(db);
    lose_unsynced(dir.path());

    let db = Database::open_with(dir.path(), options()).unwrap();
    assert_eq!(db.routing().len(), 3);
    for i in 0..170 {
        assert_eq!(latest(&db, i), Some(vec![1]), "claim {i}");
    }
    assert_eq!(db.query(SpaceId(1)).len(), 170);
}

#[test]
fn a_split_under_a_durability_window_never_keeps_half_a_commit() {
    // No seals, so nothing else flushes the window. The split makes the
    // parent's half of each 5-claim commit durable in the children; the
    // other shard's half lives in its tail and an unflushed log. The
    // split's checkpoint must cover both halves, or a crash keeps one.
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options();
    opts.io.hot_segment_seal_threshold = 100_000;
    opts.durability_window = Some(Duration::from_secs(3600));
    let db = Database::open_with(dir.path(), opts.clone()).unwrap();
    capture_checkpointed(dir.path());
    db.testing_skip_checkpoint();
    // One session throughout: closing a session would flush the window.
    let session = db.open_session().unwrap();
    write_in(&db, &session, 0..80, 1);
    let parent = db.routing().leaves()[0].shard;
    db.split_live(parent).unwrap();
    write_in(&db, &session, 80..100, 1);
    std::mem::forget(session);
    std::mem::forget(db);
    lose_unsynced(dir.path());

    let db = Database::open_with(dir.path(), opts).unwrap();
    for commit in (0..100u128).collect::<Vec<_>>().chunks(5) {
        let kept: Vec<bool> = commit.iter().map(|i| latest(&db, *i).is_some()).collect();
        assert!(
            kept.iter().all(|k| *k) || kept.iter().all(|k| !*k),
            "commit {commit:?} kept in part: {kept:?}"
        );
    }
    let kept: Vec<u128> = (0..100).filter(|i| latest(&db, *i).is_some()).collect();
    assert!(
        kept.len() >= 80,
        "everything before the split is durable: {}",
        kept.len()
    );
    assert_eq!(kept, (0..kept.len() as u128).collect::<Vec<_>>(), "a gap");
}

#[test]
fn splitting_an_unknown_shard_fails_and_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options()).unwrap();
    write(&db, 0..10, 1);
    assert!(db.split_live(999).is_err());
    assert_eq!(db.routing().len(), 2);
    assert_eq!(db.query(SpaceId(1)).len(), 10);
}
