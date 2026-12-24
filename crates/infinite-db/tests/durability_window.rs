//! D-050-52: a durability window makes commits visible at once and durable
//! within a bound, and a crash keeps a prefix of them in commit order.
//!
//! A crash is simulated by leaking the database and its sessions (nothing
//! flushes or checkpoints), then cutting shards and `commits.bin` back to
//! the last checkpoint. Session logs keep every byte written, as if the
//! kernel had written back the unsynced pages too: the worst case for the
//! durability cut, which must still drop what no cut names.

mod common;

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

/// A window that never fires on its own inside a test.
fn windowed() -> OpenOptions {
    OpenOptions {
        checkpoint_commits: 0,
        durability_window: Some(Duration::from_secs(3600)),
        ..OpenOptions::default()
    }
}

fn present(db: &Database, i: u128) -> bool {
    db.fetch_latest(NodeId::from_raw(id(i)), ReadView::Live)
        .is_some()
}

fn crash(db: Database, sessions: Vec<infinite_db::WriteSession>) {
    // The threads of a forgotten database run on, unlike a crashed one's:
    // let the block being written land first.
    while db.testing_is_sealing() {
        std::thread::yield_now();
    }
    for session in sessions {
        std::mem::forget(session);
    }
    std::mem::forget(db);
}

#[test]
fn a_windowed_commit_is_visible_before_it_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), windowed()).unwrap();
    assert_eq!(db.durability_window(), Some(Duration::from_secs(3600)));
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(id(1), vec![1])).unwrap();
    db.commit(&session).unwrap();
    assert!(present(&db, 1), "visible as soon as commit returns");
    drop(session);
    drop(db);
    // A clean close flushes the window.
    let db = Database::open_with(dir.path(), windowed()).unwrap();
    assert!(present(&db, 1));
}

#[test]
fn a_crash_keeps_what_the_last_flush_covered_and_nothing_after() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), windowed()).unwrap();
    capture_checkpointed(dir.path());
    let first = db.open_session().unwrap();
    for i in 1..=5 {
        db.import_claims(&first, vec![member(id(i), vec![1])])
            .unwrap();
        db.commit(&first).unwrap();
    }
    db.flush_durable().unwrap();
    // After the flush: more from the same session, and a new session.
    for i in 6..=8 {
        db.import_claims(&first, vec![member(id(i), vec![1])])
            .unwrap();
        db.commit(&first).unwrap();
    }
    let second = db.open_session().unwrap();
    db.import_claims(&second, vec![member(id(9), vec![1])])
        .unwrap();
    db.commit(&second).unwrap();
    for i in 1..=9 {
        assert!(present(&db, i));
    }
    crash(db, vec![first, second]);
    lose_unsynced(dir.path());

    let db = Database::open_with(dir.path(), windowed()).unwrap();
    for i in 1..=5 {
        assert!(present(&db, i), "claim {i} was flushed before the crash");
    }
    for i in 6..=9 {
        assert!(!present(&db, i), "claim {i} came after the last flush");
    }
    assert_eq!(db.checkpoint_health(), None);
    // Nothing torn: the cut removed whole groups before replay.
    assert!(
        db.torn_session_wals().is_empty(),
        "{:?}",
        db.torn_session_wals()
    );
}

#[test]
fn a_crash_never_keeps_a_later_commit_without_an_earlier_one() {
    // Session B commits after reading A's commit. Both are written but not
    // flushed. Whatever the kernel wrote back, recovery keeps neither or
    // both, never B alone.
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), windowed()).unwrap();
    capture_checkpointed(dir.path());
    let a = db.open_session().unwrap();
    let b = db.open_session().unwrap();
    db.flush_durable().unwrap();
    db.import_claims(&a, vec![member(id(1), vec![1])]).unwrap();
    db.commit(&a).unwrap();
    assert!(present(&db, 1));
    db.import_claims(&b, vec![member(id(2), vec![2])]).unwrap();
    db.commit(&b).unwrap();
    // B's log alone is made durable, as an early writeback would.
    let wal_b = dir
        .path()
        .join("sessions")
        .join(format!("{}.wal", b.id().0));
    std::fs::File::open(&wal_b).unwrap().sync_all().unwrap();
    crash(db, vec![a, b]);
    lose_unsynced(dir.path());

    let db = Database::open_with(dir.path(), windowed()).unwrap();
    assert_eq!(
        present(&db, 1),
        present(&db, 2),
        "a later commit outlived an earlier one"
    );
    assert!(!present(&db, 2));
}

#[test]
fn a_seal_flushes_the_window_first() {
    // A sealed block is durable at once. Under a window it must not hold a
    // claim whose log group a crash could still drop.
    let dir = tempfile::tempdir().unwrap();
    let mut options = windowed();
    options.shard_count = 1;
    options.io.hot_segment_seal_threshold = 4;
    let db = Database::open_with(dir.path(), options.clone()).unwrap();
    capture_checkpointed(dir.path());
    db.testing_skip_checkpoint();
    let session = db.open_session().unwrap();
    for i in 1..=10 {
        db.import_claims(&session, vec![member(id(i), vec![1])])
            .unwrap();
        db.commit(&session).unwrap();
        // The block is written behind the commit. Waiting puts the seals at
        // commits 4 and 8.
        while db.testing_is_sealing() {
            std::thread::yield_now();
        }
    }
    crash(db, vec![session]);
    lose_unsynced(dir.path());

    let db = Database::open_with(dir.path(), options).unwrap();
    // Seals ran after commits 4 and 8, each flushing first, so at least
    // claims 1..=8 are in a cut. The order holds: no gap.
    let kept: Vec<u128> = (1..=10).filter(|i| present(&db, *i)).collect();
    assert!(kept.len() >= 8, "kept {kept:?}");
    assert_eq!(
        kept,
        (1..=kept.len() as u128).collect::<Vec<_>>(),
        "a gap: {kept:?}"
    );
}

#[test]
fn reopening_without_a_window_keeps_the_cut_and_then_drops_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), windowed()).unwrap();
    capture_checkpointed(dir.path());
    let session = db.open_session().unwrap();
    db.import_claims(&session, vec![member(id(1), vec![1])])
        .unwrap();
    db.commit(&session).unwrap();
    db.flush_durable().unwrap();
    db.import_claims(&session, vec![member(id(2), vec![1])])
        .unwrap();
    db.commit(&session).unwrap();
    crash(db, vec![session]);
    lose_unsynced(dir.path());

    let plain = OpenOptions {
        checkpoint_commits: 0,
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), plain.clone()).unwrap();
    assert!(present(&db, 1));
    assert!(!present(&db, 2));
    assert_eq!(db.durability_window(), None);
    assert!(!dir.path().join("meta").join("durability_cut.bin").exists());
    // Without a window, every commit is durable when it returns.
    let session = db.open_session().unwrap();
    db.import_claims(&session, vec![member(id(3), vec![1])])
        .unwrap();
    db.commit(&session).unwrap();
    crash(db, vec![session]);
    lose_unsynced(dir.path());
    let db = Database::open_with(dir.path(), plain).unwrap();
    assert!(present(&db, 1) && present(&db, 3));
}

#[test]
fn the_window_flushes_on_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        checkpoint_commits: 0,
        durability_window: Some(Duration::from_millis(5)),
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), options.clone()).unwrap();
    capture_checkpointed(dir.path());
    let session = db.open_session().unwrap();
    db.import_claims(&session, vec![member(id(1), vec![1])])
        .unwrap();
    db.commit(&session).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    crash(db, vec![session]);
    lose_unsynced(dir.path());
    let db = Database::open_with(dir.path(), options).unwrap();
    assert!(
        present(&db, 1),
        "the flusher made it durable within the window"
    );
}

#[test]
fn a_seal_never_keeps_half_a_commit() {
    // Each commit writes two claims, usually to different shards. A seal
    // in one shard makes its half durable at once; without flushing the
    // window first, a crash could keep that half and drop the other.
    let dir = tempfile::tempdir().unwrap();
    let mut options = windowed();
    options.shard_count = 2;
    // 24 claims over two shards: each seals twice and keeps a tail, so
    // some commits have one half sealed and the other in a tail.
    options.io.hot_segment_seal_threshold = 5;
    let db = Database::open_with(dir.path(), options.clone()).unwrap();
    capture_checkpointed(dir.path());
    // No checkpoint after the seals, so only the seal's own flush counts.
    db.testing_skip_checkpoint();
    let session = db.open_session().unwrap();
    for pair in 0..12u128 {
        db.import_claims(
            &session,
            vec![
                member(id(100 + 2 * pair), vec![1]),
                member(id(101 + 2 * pair), vec![1]),
            ],
        )
        .unwrap();
        db.commit(&session).unwrap();
        // Even ids land in one shard here, so it seals out of step: by
        // the end it has sealed every left half, the other shard not every
        // right half.
        for extra in 0..2 {
            db.import_claims(
                &session,
                vec![member(id(1000 + 4 * pair + 2 * extra), vec![1])],
            )
            .unwrap();
            db.commit(&session).unwrap();
        }
    }
    let route = |i: u128| db.routing().route(NodeId::from_raw(id(i)));
    assert!((0..12u128).all(|pair| route(100 + 2 * pair) != route(101 + 2 * pair)));
    assert!((0..24u128).all(|extra| route(1000 + 2 * extra) == route(100)));
    crash(db, vec![session]);
    lose_unsynced(dir.path());

    let db = Database::open_with(dir.path(), options).unwrap();
    let mut kept = 0;
    for pair in 0..12u128 {
        let left = present(&db, 100 + 2 * pair);
        let right = present(&db, 101 + 2 * pair);
        assert_eq!(left, right, "commit {pair} kept only one half");
        kept += usize::from(left);
    }
    assert!(kept > 0, "some seal flushed the window");
}
