//! Online split under load (local probe, D-050-53).
//!
//! Loads N claims in batches, then splits one shard while a writer lane
//! keeps committing one claim at a time. Prints the split's wall time and
//! the writer's commit latencies during it. N defaults to 200,000.
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, RevisionId, SpaceId};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

fn claim(i: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(i.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835)),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![7; 32])
}

fn main() {
    let n: u128 = std::env::var("N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200_000);
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open_with(dir.path(), OpenOptions::default()).unwrap());
    let session = db.open_session().unwrap();
    for start in (0..n).step_by(1000) {
        db.import_claims(
            &session,
            (start..(start + 1000).min(n)).map(claim).collect(),
        )
        .unwrap();
        db.commit(&session).unwrap();
    }
    db.seal().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let session = db.open_session().unwrap();
            let mut lat = Vec::new();
            let mut i = n;
            while !stop.load(Ordering::SeqCst) {
                let t = Instant::now();
                db.import_claims(&session, vec![claim(i)]).unwrap();
                db.commit(&session).unwrap();
                lat.push(t.elapsed());
                i += 1;
            }
            lat
        })
    };
    std::thread::sleep(Duration::from_millis(200));
    let shard = db.routing().leaves()[0].shard;
    let t = Instant::now();
    db.split_live(shard).unwrap();
    let split = t.elapsed();
    std::thread::sleep(Duration::from_millis(200));
    stop.store(true, Ordering::SeqCst);
    let mut lat = writer.join().unwrap();
    lat.sort();
    let p = |q: f64| lat[((lat.len() - 1) as f64 * q) as usize];
    println!(
        "claims {n}  shard {shard} held ~{}  split {:.1} ms  writer commits {}  p50 {:?}  p99 {:?}  max {:?}",
        n / 8,
        split.as_secs_f64() * 1e3,
        lat.len(),
        p(0.5),
        p(0.99),
        lat.last().unwrap()
    );
}
