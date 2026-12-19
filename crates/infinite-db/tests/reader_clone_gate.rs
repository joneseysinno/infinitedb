//! One live index reader must not bring back an O(N²) publish.
//!
//! `benches/castle_threaded.rs` is the same measurement on a real IFC file
//! (`synthetic:N` stands in when the file is not on the machine). This test is
//! the gate: one writer, one reader, caught-up time within 1.5× of the
//! no-reader run, and derivation within 1s of the last commit.
//! Run it from `scripts/check.sh`. `cargo test` skips it.

use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::sealed_cut::ReadView;
use infinite_db::{Claim, InfiniteDb, NodeId, RevisionId, SpaceId};

fn claims(n: usize) -> Vec<Claim> {
    (0..n)
        .map(|index| {
            Claim::new(
                NodeId::from_raw(index as u128 + 1),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("member"),
            )
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("n"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("n"), NodeId::from_raw((index % 64) as u128 + 2))
                    .with_polarity(Polarity::Head),
            ])
            .with_payload(vec![7; 48])
        })
        .collect()
}

fn ingest(n: usize, batch: usize, reader: bool) -> (Duration, Duration) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let reader_thread = reader.then(|| {
        let (db, stop) = (Arc::clone(&db), Arc::clone(&stop));
        thread::spawn(move || {
            let hub = NodeId::from_raw(1);
            while !stop.load(Ordering::Relaxed) {
                let _ = db.incident(hub, None, None, ReadView::Live);
            }
        })
    });
    let started = Instant::now();
    let session = db.open_session().unwrap();
    for chunk in claims(n).chunks(batch) {
        db.assert_claims(&session, chunk.to_vec()).unwrap();
        db.commit(&session).unwrap();
    }
    let committed = started.elapsed();
    db.seal(Duration::from_secs(120)).expect("seal");
    let caught_up = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    if let Some(handle) = reader_thread {
        handle.join().unwrap();
    }
    (committed, caught_up)
}

#[test]
#[ignore = "release gate; scripts/check.sh runs it"]
fn live_reader_stays_within_one_and_a_half_of_no_reader() {
    let n = env::var("ID_READER_GATE_CLAIMS")
        .ok()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(100_000);
    let batch = 1_000;
    let (commit_alone, caught_alone) = ingest(n, batch, false);
    let (commit_read, caught_read) = ingest(n, batch, true);
    let lag = caught_read.saturating_sub(commit_read);
    println!(
        "claims={n} no-reader commit={commit_alone:?} caught={caught_alone:?} reader commit={commit_read:?} caught={caught_read:?} lag={lag:?}"
    );
    assert!(
        caught_read <= caught_alone.mul_f64(1.5),
        "reader caught-up {caught_read:?} exceeded 1.5× no-reader {caught_alone:?}"
    );
    assert!(
        lag <= Duration::from_secs(1),
        "derivation lagged the last commit by {lag:?}"
    );
}
