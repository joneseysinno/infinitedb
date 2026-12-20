//! B1: a checkpoint between `assert_claim` and `commit` must not drop the
//! buffered claim frames. Crash simulation restores shard lengths captured
//! after the last checkpoint.
//!
//! B4: a checkpoint must not race an in-flight commit.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use infinite_db::{Claim, CommitStage, Database, Kind, NodeId, OpenOptions, ReadView, SpaceId};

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

fn open_db(path: &std::path::Path) -> Database {
    Database::open_with(
        path,
        OpenOptions {
            checkpoint_commits: 0,
            ..OpenOptions::default()
        },
    )
    .unwrap()
}

fn claim_present(db: &Database, id: u128) -> bool {
    db.fetch_latest(NodeId::from_raw(id), ReadView::Live)
        .is_some()
}

#[test]
fn checkpoint_from_another_session_wipes_buffered_claim_frames() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    capture_checkpointed(dir.path());

    let pending = db.open_session().unwrap();
    db.assert_claim(&pending, member(11, vec![1])).unwrap();

    let other = db.open_session().unwrap();
    db.assert_claim(&other, member(12, vec![2])).unwrap();
    db.commit(&other).unwrap();
    db.checkpoint().unwrap();
    capture_checkpointed(dir.path());

    db.commit(&pending).unwrap();
    db.testing_skip_checkpoint();
    drop(pending);
    drop(other);
    drop(db);

    lose_unsynced(dir.path());
    let reopened = open_db(dir.path());
    assert!(
        claim_present(&reopened, 11),
        "commit returned Ok after a checkpoint wiped the buffered claim frames"
    );
    assert!(claim_present(&reopened, 12));
}

#[test]
fn seal_between_assert_and_commit_in_one_session_loses_the_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    capture_checkpointed(dir.path());

    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(21, vec![3])).unwrap();
    db.seal().unwrap();
    capture_checkpointed(dir.path());
    db.commit(&session).unwrap();

    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    lose_unsynced(dir.path());
    let reopened = open_db(dir.path());
    assert!(
        claim_present(&reopened, 21),
        "assert_claim, seal, commit lost the Ok commit across a crash"
    );
}

#[test]
fn same_scenario_without_interleaving_survives() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(dir.path());
    capture_checkpointed(dir.path());

    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(31, vec![4])).unwrap();
    db.commit(&session).unwrap();

    db.testing_skip_checkpoint();
    drop(session);
    drop(db);

    lose_unsynced(dir.path());
    let reopened = open_db(dir.path());
    assert!(claim_present(&reopened, 31));
}

fn checkpoint_blocked_at(stage: CommitStage) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(open_db(dir.path()));
    capture_checkpointed(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(61, vec![6])).unwrap();

    let finished = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    db.testing_on_commit_stage({
        let db = Arc::clone(&db);
        let finished = Arc::clone(&finished);
        let started = Arc::clone(&started);
        move |seen| {
            if seen != stage {
                return;
            }
            started.store(true, Ordering::SeqCst);
            let checkpoint_db = Arc::clone(&db);
            let done = Arc::clone(&finished);
            thread::spawn(move || {
                checkpoint_db.checkpoint().unwrap();
                done.store(true, Ordering::SeqCst);
            });
            thread::sleep(Duration::from_millis(100));
            assert!(
                !finished.load(Ordering::SeqCst),
                "checkpoint finished while commit was still at {stage:?}"
            );
            db.testing_skip_checkpoint();
        }
    });

    db.commit(&session).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !finished.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < deadline,
            "checkpoint did not finish after commit returned"
        );
        thread::sleep(Duration::from_millis(5));
    }
    assert!(started.load(Ordering::SeqCst));

    drop(session);
    drop(db);

    lose_unsynced(dir.path());
    let reopened = open_db(dir.path());
    assert!(
        claim_present(&reopened, 61),
        "durable commit lost when checkpoint raced {stage:?}"
    );
}

#[test]
fn checkpoint_blocks_until_commit_passes_wal_sync() {
    checkpoint_blocked_at(CommitStage::AfterWalSync);
}

#[test]
fn checkpoint_blocks_until_commit_publishes() {
    checkpoint_blocked_at(CommitStage::AfterPublish);
}

#[test]
fn checkpoint_blocks_until_commit_records() {
    checkpoint_blocked_at(CommitStage::AfterRecordCommit);
}

#[test]
#[ignore = "B4 stress; debug exceeds 5s; run in release"]
fn concurrent_commits_and_seals_survive_unsynced_crash() {
    if cfg!(debug_assertions) {
        eprintln!("skipping B4 stress in debug; run with --release");
        return;
    }
    let started = Instant::now();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open_with(
            dir.path(),
            OpenOptions {
                checkpoint_commits: 3,
                ..OpenOptions::default()
            },
        )
        .unwrap(),
    );
    capture_checkpointed(dir.path());

    let stop = Arc::new(AtomicBool::new(false));
    let seal_db = Arc::clone(&db);
    let seal_stop = Arc::clone(&stop);
    let sealer = thread::spawn(move || {
        while !seal_stop.load(Ordering::SeqCst) {
            let _ = seal_db.seal();
        }
    });

    let next_id = Arc::new(AtomicU64::new(1));
    let mut writers = Vec::new();
    for _ in 0..4 {
        let db = Arc::clone(&db);
        let next_id = Arc::clone(&next_id);
        writers.push(thread::spawn(move || {
            let session = db.open_session().unwrap();
            for _ in 0..500 {
                let id = next_id.fetch_add(1, Ordering::SeqCst) as u128;
                db.assert_claim(&session, member(id, vec![id as u8]))
                    .unwrap();
                db.commit(&session).unwrap();
            }
        }));
    }
    for writer in writers {
        writer.join().unwrap();
    }
    stop.store(true, Ordering::SeqCst);
    sealer.join().unwrap();

    db.checkpoint().unwrap();
    capture_checkpointed(dir.path());

    db.testing_skip_checkpoint();
    drop(db);

    lose_unsynced(dir.path());
    let reopened = Database::open(dir.path()).unwrap();
    for id in 1..=2_000u128 {
        assert!(
            claim_present(&reopened, id),
            "committed id {id} missing after crash"
        );
    }
    let _ = started;
}

/// C2: a tail sealed after a checkpoint must not make that checkpoint's tail
/// length a floor the new, shorter tail fails.
fn sealing_db(path: &std::path::Path) -> Database {
    Database::open_with(
        path,
        OpenOptions {
            shard_count: 1,
            checkpoint_commits: 0,
            io: infinite_db::io_thread::IoThreadConfig {
                hot_segment_seal_threshold: 20,
                ..infinite_db::io_thread::IoThreadConfig::default()
            },
            ..OpenOptions::default()
        },
    )
    .unwrap()
}

fn seal_after_checkpoint_then_crash(path: &std::path::Path) {
    let db = sealing_db(path);
    let session = db.open_session().unwrap();
    for id in 0..15u128 {
        db.assert_claim(&session, member(id, vec![0; 64])).unwrap();
        db.commit(&session).unwrap();
    }
    db.checkpoint().unwrap();
    // The automatic seal at 20 claims truncates the tail the checkpoint measured.
    for id in 15..25u128 {
        db.assert_claim(&session, member(id, vec![1; 8])).unwrap();
        db.commit(&session).unwrap();
    }
    db.testing_skip_checkpoint();
}

#[test]
fn a_crash_after_an_automatic_seal_still_opens() {
    let dir = tempfile::tempdir().unwrap();
    seal_after_checkpoint_then_crash(dir.path());
    let db = sealing_db(dir.path());
    for id in 0..25u128 {
        assert!(claim_present(&db, id), "claim {id} after reopen");
    }
}

#[test]
fn a_power_loss_after_an_automatic_seal_recovers_from_the_wal() {
    let dir = tempfile::tempdir().unwrap();
    seal_after_checkpoint_then_crash(dir.path());
    // The seal fsynced the truncated tail; every append after it is lost.
    let tail = dir.path().join("shards").join("0.log");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&tail)
        .unwrap()
        .set_len(8)
        .unwrap();
    let db = sealing_db(dir.path());
    for id in 0..25u128 {
        assert!(claim_present(&db, id), "claim {id} after reopen");
    }
}

#[test]
fn a_tail_shorter_than_its_checkpoint_without_a_seal_is_still_corruption() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = sealing_db(dir.path());
        let session = db.open_session().unwrap();
        for id in 0..10u128 {
            db.assert_claim(&session, member(id, vec![0; 64])).unwrap();
            db.commit(&session).unwrap();
        }
        db.checkpoint().unwrap();
        db.testing_skip_checkpoint();
    }
    let tail = dir.path().join("shards").join("0.log");
    let len = std::fs::metadata(&tail).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&tail)
        .unwrap()
        .set_len(len - 20)
        .unwrap();
    assert!(
        Database::open_with(
            dir.path(),
            OpenOptions {
                shard_count: 1,
                ..OpenOptions::default()
            }
        )
        .is_err()
    );
}

fn block_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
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

/// Seal three revisions of id 7 into blocks, compact, then put the
/// pre-compaction blocks back: what a crash between writing the merged
/// block and deleting the old ones leaves on disk.
fn compaction_crash(path: &std::path::Path, policy: infinite_db::catalog::CompactionPolicy) {
    let saved = tempfile::tempdir().unwrap();
    let db = Database::open(path).unwrap();
    let session = db.open_session().unwrap();
    for revision in 0..3u8 {
        db.assert_claim(&session, member(7, vec![revision]))
            .unwrap();
        db.commit(&session).unwrap();
        db.seal().unwrap();
    }
    db.assert_claim(&session, member(8, vec![0])).unwrap();
    db.commit(&session).unwrap();
    db.seal().unwrap();
    let old = block_files(path);
    for file in &old {
        std::fs::copy(file, saved.path().join(file.file_name().unwrap())).unwrap();
    }
    db.compact(policy).unwrap();
    drop(db);
    for file in &old {
        std::fs::copy(saved.path().join(file.file_name().unwrap()), file).unwrap();
    }
}

// H2: recovery deduped tail claims but kept duplicate blocks, so history
// doubled after a crash mid-compaction.
#[test]
fn a_crash_mid_compaction_does_not_duplicate_history() {
    let dir = tempfile::tempdir().unwrap();
    compaction_crash(dir.path(), infinite_db::catalog::CompactionPolicy::KeepAll);
    let leftover = block_files(dir.path()).len();
    let db = Database::open(dir.path()).unwrap();
    let id = NodeId::from_raw(7);
    assert_eq!(db.history(id, ReadView::Live).len(), 3);
    assert_eq!(db.revision_count(id, ReadView::Live, false), 3);
    assert_eq!(
        db.fetch_latest(id, ReadView::Live).unwrap().payload(),
        &[2u8][..]
    );
    assert_eq!(db.history(NodeId::from_raw(8), ReadView::Live).len(), 1);
    drop(db);
    // The replaced blocks are gone once open has proven them redundant.
    assert!(block_files(dir.path()).len() < leftover);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(db.history(id, ReadView::Live).len(), 3);
    db.compact(infinite_db::catalog::CompactionPolicy::KeepAll)
        .unwrap();
    assert_eq!(db.history(id, ReadView::Live).len(), 3);
}

#[test]
fn a_crash_mid_latest_only_compaction_keeps_one_latest() {
    let dir = tempfile::tempdir().unwrap();
    compaction_crash(
        dir.path(),
        infinite_db::catalog::CompactionPolicy::LatestOnly,
    );
    let db = Database::open(dir.path()).unwrap();
    let id = NodeId::from_raw(7);
    let history = db.history(id, ReadView::Live);
    let mut keys: Vec<_> = history.iter().map(|claim| claim.revision()).collect();
    keys.dedup();
    assert_eq!(keys.len(), history.len(), "no revision appears twice");
    assert_eq!(
        db.fetch_latest(id, ReadView::Live).unwrap().payload(),
        &[2u8][..]
    );
}
