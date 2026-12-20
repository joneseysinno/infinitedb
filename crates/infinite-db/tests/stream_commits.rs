//! Streams of small commits (D-050-49): one-shard commits in one round trip,
//! queued commit-log appends, and paced checkpoints.

use std::sync::Arc;

use infinite_db::io_thread::IoThreadConfig;
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, RevisionId, SpaceId};

fn member(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
}

fn id(i: u128) -> u128 {
    i.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835)
}

#[test]
fn one_claim_commits_are_visible_at_once_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        // Seal often, so seals run inside the one-round-trip commit.
        io: IoThreadConfig {
            hot_segment_seal_threshold: 7,
            ..IoThreadConfig::default()
        },
        checkpoint_commits: 5,
        ..OpenOptions::default()
    };
    {
        let db = Database::open_with(dir.path(), options.clone()).unwrap();
        let session = db.open_session().unwrap();
        for i in 1..=300u128 {
            db.import_claims(&session, vec![member(id(i))]).unwrap();
            let outcome = db.commit(&session).unwrap();
            // Visible to the next read on this thread.
            assert!(
                db.live_view()
                    .fetch_latest(NodeId::from_raw(id(i)))
                    .is_some()
            );
            // The queued commit record is already findable.
            db.cut_for_revision(session.id(), outcome.checkpoint.last_revision)
                .unwrap();
        }
        assert_eq!(db.checkpoint_health(), None);
    }
    let db = Database::open_with(dir.path(), options).unwrap();
    assert_eq!(db.query(SpaceId(1)).len(), 300);
}

#[test]
fn many_lanes_of_small_commits_lose_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        checkpoint_commits: 1,
        ..OpenOptions::default()
    };
    {
        let db = Arc::new(Database::open_with(dir.path(), options.clone()).unwrap());
        let lanes: Vec<_> = (0..6u128)
            .map(|lane| {
                let db = Arc::clone(&db);
                std::thread::spawn(move || {
                    let session = db.open_session().unwrap();
                    for i in 0..150u128 {
                        db.import_claims(&session, vec![member(id(lane * 1000 + i + 1))])
                            .unwrap();
                        db.commit(&session).unwrap();
                    }
                })
            })
            .collect();
        for lane in lanes {
            lane.join().unwrap();
        }
        assert_eq!(db.query(SpaceId(1)).len(), 900);
    }
    let db = Database::open_with(dir.path(), options).unwrap();
    assert_eq!(db.query(SpaceId(1)).len(), 900);
}

#[test]
fn pacing_off_checkpoints_on_the_count_alone() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        checkpoint_commits: 3,
        checkpoint_overhead: None,
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), options).unwrap();
    let session = db.open_session().unwrap();
    let checkpoint = dir.path().join("meta").join("checkpoint.bin");
    let mut seen = std::collections::BTreeSet::new();
    for i in 1..=12u128 {
        db.import_claims(&session, vec![member(id(i))]).unwrap();
        db.commit(&session).unwrap();
        if i % 3 == 0 {
            // Every third commit rewrites the checkpoint.
            seen.insert(std::fs::read(&checkpoint).unwrap());
        }
    }
    assert_eq!(seen.len(), 4, "four distinct checkpoints");
}

#[test]
fn a_session_opened_after_a_commit_stamps_after_it() {
    // Per-session clocks share nothing, so a new session's first stamp
    // could sort before what an older session already committed: inside
    // one millisecond (logical counters decide) or when the older clock
    // ran ahead. D-050-50 seeds every new clock past the newest commit.
    // Pushing the first clock two seconds ahead makes the race certain.
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), OpenOptions::default()).unwrap();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let target = id(1);
    let first = db.open_session().unwrap();
    first.receive(infinite_db::HlcStamp {
        physical_ms: now_ms + 2_000,
        logical: 40,
        session: u32::MAX - 7,
        sequence: 0,
    });
    let older = db
        .assert_claim(&first, member(target).with_payload(vec![1]))
        .unwrap();
    db.commit(&first).unwrap();
    let second = db.open_session().unwrap();
    let newer = db
        .assert_claim(&second, member(target).with_payload(vec![2]))
        .unwrap();
    assert!(newer > older, "{newer} stamps before {older}");
    db.commit(&second).unwrap();
    let latest = db
        .live_view()
        .fetch_latest(NodeId::from_raw(target))
        .unwrap();
    assert_eq!(latest.payload(), &[2], "the later session lost");
}
