//! A full tail is written to its block behind the commits (D-050-80).
#![cfg(feature = "fault-injection")]

use std::path::Path;
use std::time::{Duration, Instant};

use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId};

fn options(seal_at: usize) -> OpenOptions {
    let mut options = OpenOptions {
        shard_count: 2,
        checkpoint_commits: 0,
        ..OpenOptions::default()
    };
    options.io.hot_segment_seal_threshold = seal_at;
    options
}

fn member(id: u128, step: u8) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![step; 50])
}

fn commit(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    for claim in claims {
        db.assert_claim(&session, claim).unwrap();
    }
    db.commit(&session).unwrap();
}

fn step_of(db: &Database, id: u128) -> Option<u8> {
    db.fetch_latest(NodeId::from_raw(id), ReadView::Live)
        .map(|claim| claim.payload()[0])
}

fn wait_for_seals(db: &Database) {
    while db.testing_is_sealing() {
        std::thread::yield_now();
    }
}

fn blocks(root: &Path) -> usize {
    std::fs::read_dir(root)
        .unwrap()
        .flatten()
        .map(|entry| match entry.path() {
            path if path.is_dir() => blocks(&path),
            path => usize::from(path.extension().is_some_and(|end| end == "blk")),
        })
        .sum()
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

/// Edits of the same ids land before, during and after each seal, and every
/// read in between sees each id once, at its newest.
#[test]
fn reads_are_whole_while_blocks_are_written() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options(40)).unwrap();
    let mut during = 0;
    for step in 0..120u8 {
        commit(&db, (0..10).map(|id| member(id, step)).collect());
        during += usize::from(db.testing_is_sealing());
        for id in 0..10 {
            assert_eq!(step_of(&db, id), Some(step));
            let history = db.claims_for(NodeId::from_raw(id));
            let steps: Vec<u8> = history.iter().map(|claim| claim.payload()[0]).collect();
            assert_eq!(steps, (0..=step).collect::<Vec<_>>(), "id {id}");
        }
    }
    assert!(during > 0, "no read ran during a seal");
    wait_for_seals(&db);
    let written = blocks(dir.path());
    assert!(written > 4, "{written} blocks");
    drop(db);
    let db = Database::open_with(dir.path(), options(40)).unwrap();
    assert!((0..10).all(|id| step_of(&db, id) == Some(119)));
    assert_eq!(db.occupancy().iter().sum::<usize>(), 1200);
}

#[test]
fn a_failed_background_seal_keeps_every_claim_and_tries_again() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options(8)).unwrap();
    let shards = [0, 1].map(|n| dir.path().join("shards").join(n.to_string()));
    for shard in &shards {
        std::fs::write(shard, b"in the way").unwrap();
    }
    let mut next = 0;
    let mut write = |count: u128| {
        for _ in 0..count {
            commit(&db, vec![member(next, 1)]);
            next += 1;
        }
        next
    };
    write(40);
    wait_for_seals(&db);
    write(1);
    // The failure is on record, and a checkpoint can still be taken.
    assert!(db.checkpoint_health().is_some());
    db.checkpoint().unwrap();
    for shard in &shards {
        std::fs::remove_file(shard).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while blocks(dir.path()) < 2 {
        assert!(Instant::now() < deadline, "the seal was not tried again");
        write(1);
        std::thread::sleep(Duration::from_millis(5));
    }
    wait_for_seals(&db);
    let count = write(1);
    let crashed = tempfile::tempdir().unwrap();
    copy(dir.path(), crashed.path());
    for db in [db, Database::open_with(crashed.path(), options(8)).unwrap()] {
        assert!((0..count).all(|id| step_of(&db, id) == Some(1)));
        assert_eq!(db.occupancy().iter().sum::<usize>(), count as usize);
    }
}

/// A checkpoint drops the session logs, and under a durability window
/// recovery trusts a tail only as far as the last checkpoint measured it. One
/// taken around a seal must not leave claims that neither has.
#[test]
fn a_checkpoint_taken_during_a_seal_keeps_what_it_covers() {
    for window in [None, Some(Duration::from_secs(3600))] {
        let dir = tempfile::tempdir().unwrap();
        let options = || OpenOptions {
            durability_window: window,
            ..options(16)
        };
        let db = Database::open_with(dir.path(), options()).unwrap();
        let mut during = 0;
        for round in 0..30u128 {
            for at in 0..5 {
                let first = (round * 5 + at) * 8;
                commit(&db, (first..first + 8).map(|id| member(id, 1)).collect());
            }
            during += usize::from(db.testing_is_sealing());
            db.checkpoint().unwrap();
            // Not covered by it: may go under a window, never in part.
            commit(&db, vec![member(10_000 + round, 2)]);
            wait_for_seals(&db);
            let crashed = tempfile::tempdir().unwrap();
            copy(dir.path(), crashed.path());
            let again = Database::open_with(crashed.path(), options()).unwrap();
            let covered = (round + 1) * 40;
            let lost = (0..covered).filter(|id| step_of(&again, *id).is_none());
            assert_eq!(lost.count(), 0, "round {round}, window {window:?}");
            if window.is_none() {
                assert_eq!(step_of(&again, 10_000 + round), Some(2));
            }
        }
        assert!(during > 0, "no checkpoint met a seal");
    }
}
