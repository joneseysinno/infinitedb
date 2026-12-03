//! G0. A commit near the end of a fill must not cost more than twice a commit
//! near the start. Stock 0.5.0 fails this at any size that builds a tail.

use std::time::{Duration, Instant};

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};

fn claim(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("self"), NodeId::from_raw(id)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("ref"), NodeId::from_raw(id.wrapping_add(1)))
            .with_polarity(Polarity::Head),
    ])
    .with_payload(id.to_le_bytes().to_vec())
}

fn commit_band(sessions: usize, total: usize, batch: usize) -> (Duration, Duration) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let mut writers = Vec::new();
    for _ in 0..sessions {
        writers.push(db.open_session().unwrap());
    }
    let mut times = Vec::new();
    let mut next = 1u128;
    while (next as usize) <= total {
        let session = &writers[times.len() % writers.len()];
        let end = (next + batch as u128 - 1).min(total as u128);
        while next <= end {
            db.assert_claim(session, claim(next)).unwrap();
            next += 1;
        }
        let durable = db.sync_session_wal(session).unwrap();
        let started = Instant::now();
        db.commit_session_intent(session, &durable).unwrap();
        times.push(started.elapsed());
    }
    assert!(times.len() >= 10, "need enough commits to compare fill bands");
    let early = times[times.len() / 10];
    let late = times[times.len() * 9 / 10];
    (early, late)
}

#[test]
fn commit_latency_at_ninety_percent_is_within_twice_ten_percent() {
    for sessions in [1usize, 2] {
        let (early, late) = commit_band(sessions, 2_000, 100);
        assert!(
            late <= early.saturating_mul(2) + Duration::from_millis(2),
            "{sessions} sessions: commit at 90% fill {late:?} exceeded 2× the commit at 10% fill {early:?}"
        );
    }
}
