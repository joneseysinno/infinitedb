//! Several people on one database at the same moment, looking for what
//! Jepsen has found in other databases: commits seen half, updates lost
//! without a word, snapshots that disagree on the order of commits, and
//! feeds that skip.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use infinite_db::{
    Claim, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId, VersionVector,
};

const WRITERS: u64 = 6;

fn cell(id: u128, value: u64) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("cell"),
    )
    .with_payload(value.to_le_bytes().to_vec())
}

fn value(claim: &Claim) -> u64 {
    u64::from_le_bytes(claim.payload().try_into().unwrap())
}

/// Blocks are sealed and checkpoints run all the time, as in a long day.
fn busy() -> OpenOptions {
    let mut options = OpenOptions {
        checkpoint_commits: 7,
        checkpoint_overhead: None,
        memory_budget: Some(64 << 10),
        ..Default::default()
    };
    options.io.hot_segment_seal_threshold = 50;
    options
}

/// Every commit gives one value to the same 9 ids, in many shards.
#[test]
fn nobody_sees_half_a_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), busy()).unwrap();
    let ids: Vec<NodeId> = (0..9).map(NodeId::from_raw).collect();
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                let mut last: Option<VersionVector> = None;
                while !done.load(Ordering::Relaxed) {
                    let cut = db.seal(Duration::from_secs(20)).unwrap();
                    let live = db.live_view();
                    for (what, seen) in [
                        (
                            "cut",
                            ids.iter()
                                .map(|id| db.fetch_latest(*id, ReadView::Sealed(&cut)))
                                .collect::<Vec<_>>(),
                        ),
                        (
                            "live view",
                            ids.iter().map(|id| live.fetch_latest(*id)).collect(),
                        ),
                    ] {
                        let values: BTreeSet<Option<u64>> =
                            seen.iter().map(|claim| claim.as_ref().map(value)).collect();
                        assert_eq!(values.len(), 1, "half a commit in a {what}: {values:?}");
                    }
                    // A later cut never takes back what an earlier one had.
                    let now = db.inner().capture_version_vector();
                    if let Some(last) = last.replace(now.clone()) {
                        for (session, revision) in last.iter() {
                            assert!(now.admits(*session, *revision));
                        }
                    }
                }
            });
        }
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let (db, ids) = (&db, &ids);
                scope.spawn(move || {
                    for turn in 0..120 {
                        let session = db.open_session().unwrap();
                        let number = writer * 1_000 + turn;
                        let claims = ids.iter().map(|id| cell(id.raw(), number)).collect();
                        db.assert_claims(&session, claims).unwrap();
                        db.commit(&session).unwrap();
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
    });
    let seen = db.fetch(ids[0], ReadView::Live).len();
    assert_eq!(seen as u64, WRITERS * 120);
}

/// Everybody reads a number and writes it back one higher, without asking
/// the others. Two who read the same number overwrite each other: the
/// database takes both (it does not refuse), keeps both, and tells at least
/// one of the two at its commit.
#[test]
fn an_overwritten_edit_is_kept_and_somebody_is_told() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), busy()).unwrap();
    let id = NodeId::from_raw(1);
    let session = db.open_session().unwrap();
    db.assert_claim(&session, cell(1, 0)).unwrap();
    db.commit(&session).unwrap();
    // For each edit: the revision it was made from, its own, and what its
    // commit said was there already.
    let edits: Mutex<Vec<(RevisionId, RevisionId, BTreeSet<RevisionId>)>> = Mutex::default();
    thread::scope(|scope| {
        for _ in 0..WRITERS {
            scope.spawn(|| {
                let session = db.open_session().unwrap();
                for _ in 0..100 {
                    let read = db.fetch_latest(id, ReadView::Live).unwrap();
                    let own = db
                        .assert_claim(&session, cell(1, value(&read) + 1))
                        .unwrap();
                    let outcome = db.commit(&session).unwrap();
                    let told = outcome.collisions[0].revisions().into_iter().collect();
                    edits.lock().unwrap().push((read.revision(), own, told));
                }
            });
        }
    });
    let edits = edits.into_inner().unwrap();
    let kept: BTreeSet<RevisionId> = db
        .fetch(id, ReadView::Live)
        .iter()
        .map(Claim::revision)
        .collect();
    assert_eq!(kept.len() as u64, WRITERS * 100 + 1);
    let mut from: BTreeMap<RevisionId, Vec<_>> = BTreeMap::new();
    for (read, own, told) in &edits {
        assert!(kept.contains(own), "an edit is gone");
        from.entry(*read).or_default().push((own, told));
    }
    let mut overwritten = 0;
    for rivals in from.values() {
        for (at, (own, told)) in rivals.iter().enumerate() {
            for (other, other_told) in &rivals[at + 1..] {
                overwritten += 1;
                assert!(
                    told.contains(other) || other_told.contains(own),
                    "{own:?} and {other:?} replaced each other and nobody was told"
                );
            }
        }
    }
    // Otherwise this run tested nothing.
    assert!(overwritten > 0);
}

/// A sync that follows the feed while everybody writes gets each claim once.
#[test]
fn a_feed_read_during_the_rush_skips_and_repeats_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), busy()).unwrap();
    let done = AtomicBool::new(false);
    let mut got: Vec<(NodeId, RevisionId)> = Vec::new();
    thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut got = Vec::new();
            let mut cursor = VersionVector::new();
            loop {
                let last = done.load(Ordering::SeqCst);
                let mut feed = db.subscribe(&cursor).unwrap();
                loop {
                    let part = feed.next_chunk(17);
                    if part.is_empty() {
                        break;
                    }
                    got.extend(part.iter().map(|claim| (claim.id(), claim.revision())));
                }
                cursor = feed.cursor();
                if last {
                    return got;
                }
            }
        });
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let db = &db;
                scope.spawn(move || {
                    let mut session = db.open_session().unwrap();
                    for turn in 0..200u64 {
                        if turn % 3 == 0 {
                            session = db.open_session().unwrap();
                        }
                        let id = u128::from(writer * 1_000 + turn);
                        db.assert_claims(&session, vec![cell(id, 0), cell(id + 500, 0)])
                            .unwrap();
                        db.commit(&session).unwrap();
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::SeqCst);
        got = reader.join().unwrap();
    });
    let once: BTreeSet<_> = got.iter().copied().collect();
    assert_eq!(once.len(), got.len(), "a claim came twice");
    assert_eq!(once.len() as u64, WRITERS * 200 * 2, "a claim never came");
}
