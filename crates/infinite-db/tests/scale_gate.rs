//! G0. A commit near the end of a fill must not cost more than twice a commit
//! near the start. The bands are wide enough that a mild per-commit linear
//! term fails the 2× check. The release gate for a real IFC file is
//! `cargo bench --bench ifc_ingest -- <file.ifc> ...`, which asserts the same
//! ratio on that run.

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
    assert!(
        times.len() >= 10,
        "need enough commits to compare fill bands"
    );
    let early = median_band(&times, 1, 10);
    let late = median_band(&times, 9, 10);
    (early, late)
}

/// Median of the commits around `numer/denom` of the run, so one seal spike
/// does not decide the ratio and a whole late band that grew still does.
fn median_band(times: &[Duration], numer: usize, denom: usize) -> Duration {
    let center = times.len() * numer / denom;
    let width = (times.len() / 10).max(3);
    let start = center.saturating_sub(width / 2);
    let end = (start + width).min(times.len());
    let start = end.saturating_sub(width);
    let mut window = times[start..end].to_vec();
    window.sort();
    window[window.len() / 2]
}

fn commit_p50_at(ids: usize) -> Duration {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    for id in 1..=ids as u128 {
        db.assert_claim(&session, claim(id).with_payload(vec![0u8; 200]))
            .unwrap();
        db.commit(&session).unwrap();
    }
    let mut times = Vec::new();
    for id in (ids as u128 + 1)..=(ids as u128 + 40) {
        db.assert_claim(&session, claim(id).with_payload(vec![0u8; 200]))
            .unwrap();
        let started = Instant::now();
        db.commit(&session).unwrap();
        times.push(started.elapsed());
    }
    times.sort();
    times[times.len() / 2]
}

/// S5: commit cost must stop growing with the ledger. Release-only; debug
/// is too slow and too noisy for the 2× bound.
#[test]
fn commit_p50_at_100k_ids_is_at_most_twice_1k() {
    if cfg!(debug_assertions) {
        eprintln!("skipping S5 scale gate in debug; run with --release");
        return;
    }
    let p50_1k = commit_p50_at(1_000);
    let p50_100k = commit_p50_at(100_000);
    eprintln!("commit p50: 1k ids {p50_1k:?}, 100k ids {p50_100k:?}");
    assert!(
        p50_100k <= p50_1k.saturating_mul(2),
        "commit p50 at 100k ids {p50_100k:?} exceeded 2× the p50 at 1k ids {p50_1k:?}"
    );
}

#[test]
fn commit_latency_at_ninety_percent_is_within_twice_ten_percent() {
    for sessions in [1usize, 2] {
        let (early, late) = commit_band(sessions, 8_000, 200);
        assert!(
            late <= early.saturating_mul(2) + Duration::from_millis(2),
            "{sessions} sessions: commit at 90% fill {late:?} exceeded 2× the commit at 10% fill {early:?}"
        );
    }
}

/// A long history costs a commit nothing (D-050-72). The history is longer
/// than a shard's tail holds, so the run also seals it.
#[test]
fn commits_to_one_id_do_not_slow_down_with_its_history() {
    const BATCH: usize = 1_000;
    const BATCHES: usize = 90;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let mut times = Vec::new();
    for _ in 0..if cfg!(debug_assertions) { 10 } else { BATCHES } {
        for _ in 0..BATCH {
            db.assert_claim(&session, claim(1)).unwrap();
        }
        let started = Instant::now();
        db.commit(&session).unwrap();
        times.push(started.elapsed());
    }
    if cfg!(debug_assertions) {
        return;
    }
    let (early, late) = (median_band(&times, 1, 10), median_band(&times, 9, 10));
    let slowest = times.iter().max().unwrap();
    // Quadratic code took over 30x at this size.
    assert!(late <= early * 6, "commit went from {early:?} to {late:?}");
    // The seal looks up every revision it moves. A scan each took 9 s.
    assert!(
        *slowest < Duration::from_secs(3),
        "a commit took {slowest:?}"
    );
}

/// Indexing a claim is linear in the nodes it names (D-050-72).
#[test]
fn a_claim_with_many_endpoints_is_indexed_in_linear_time() {
    if cfg!(debug_assertions) {
        return;
    }
    let ingest = |ends: u128| {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path()).unwrap();
        let session = db.open_session().unwrap();
        let ends = (0..ends)
            .map(|end| Endpoint::new(Role::new("n"), NodeId::from_raw(100 + end)))
            .collect();
        let wide = Claim::new(
            NodeId::from_raw(1),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("group"),
        )
        .with_endpoints(ends);
        let started = Instant::now();
        db.assert_claim(&session, wide).unwrap();
        db.commit(&session).unwrap();
        db.wait_indexes().unwrap();
        started.elapsed()
    };
    let (small, large) = (ingest(20_000), ingest(160_000));
    // Eight times the ends: linear is 8x, quadratic was about 50x.
    assert!(large <= small * 24, "{small:?} became {large:?}");
}
