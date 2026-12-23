//! What a server pays for many small ledgers open at once, each with its
//! own threads and then on one `EngineRuntime` (D-050-70, SES feedback
//! F-22). Linux only: it reads `/proc/self`.
//!
//! cargo run --release --example many_ledgers -- own|shared 100

use std::time::Instant;

use infinite_db::{
    Claim, Database, EngineRuntime, Kind, NodeId, OpenOptions, RevisionId, RuntimeOptions, SpaceId,
};

const CLAIMS: u128 = 1_000;

fn status(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .and_then(|rest| rest.split_whitespace().next()?.parse().ok())
        .unwrap_or(0)
}

fn main() {
    let mut args = std::env::args().skip(1);
    let shared = args.next().as_deref() == Some("shared");
    let ledgers: usize = args.next().and_then(|n| n.parse().ok()).unwrap_or(20);
    let dir = tempfile::tempdir().unwrap();
    let path = |n: usize| dir.path().join(n.to_string());
    for n in 0..ledgers {
        let db = Database::open(path(n)).unwrap();
        let session = db.open_session().unwrap();
        for id in 0..CLAIMS {
            let claim = Claim::new(
                NodeId::from_raw(id),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("line"),
            )
            .with_payload(vec![id as u8; 200]);
            db.assert_claim(&session, claim).unwrap();
        }
        let durable = db.sync_session_wal(&session).unwrap();
        db.commit_session_intent(&session, &durable).unwrap();
    }
    let runtime = shared.then(|| {
        EngineRuntime::new(RuntimeOptions {
            block_cache_bytes: Some(16 << 20),
            ..RuntimeOptions::default()
        })
        .unwrap()
    });
    let (threads, memory) = (status("Threads:"), status("VmRSS:"));
    let start = Instant::now();
    let open: Vec<Database> = (0..ledgers)
        .map(|n| {
            let options = OpenOptions {
                runtime: runtime.clone(),
                ..OpenOptions::default()
            };
            Database::open_with(path(n), options).unwrap()
        })
        .collect();
    let opened = start.elapsed();
    println!(
        "{ledgers} ledgers, {}: open {:.1} ms each, {} threads, {:.1} MB more",
        if shared { "one runtime" } else { "own threads" },
        opened.as_secs_f64() * 1e3 / ledgers as f64,
        status("Threads:") - threads + runtime.map_or(0, |r| r.threads() as u64),
        (status("VmRSS:") - memory) as f64 / 1024.0,
    );
    let start = Instant::now();
    drop(open);
    println!(
        "  close {:.1} ms each",
        start.elapsed().as_secs_f64() * 1e3 / ledgers as f64
    );
}
