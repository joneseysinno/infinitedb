//! What many project databases in one server process cost in memory, and what
//! a backup costs the people who are writing.
//!
//! ```text
//! cargo run --release --example server_memory -- build DIR 20 60000
//! cargo run --release --example server_memory -- serve DIR plain
//! cargo run --release --example server_memory -- serve DIR small
//! ```
//!
//! `build` writes 20 databases of 60,000 claims each, a third of them records
//! and the rest links between them. `serve` opens them all as a server would,
//! reads and writes for a while, and backs each one up under the writes.
//! `plain` uses the default options and `small` those for a small server. Run
//! each in a process of its own: freed memory stays with the process.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use infinite_db::claim::Endpoint;
use infinite_db::kind::Role;
use infinite_db::{
    Claim, Database, EngineRuntime, Kind, NodeId, OpenOptions, ReadView, RevisionId,
    RuntimeOptions, SpaceId,
};

const MIB: u64 = 1 << 20;

fn claim(id: u64, records: u64) -> Claim {
    let at = |n: u64| NodeId::from_raw(u128::from(n) + 1);
    let kind = if id < records { "member" } else { "supports" };
    let claim = Claim::new(at(id), RevisionId::ZERO, SpaceId(1), Kind::new(kind));
    if id < records {
        return claim.with_payload(format!("{id:0>200}").into_bytes());
    }
    let mixed = id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    claim.with_endpoints(vec![
        Endpoint::new(Role::new("from"), at(mixed % records)),
        Endpoint::new(Role::new("to"), at((mixed >> 32) % records)),
    ])
}

fn write(db: &Database, claims: impl Iterator<Item = Claim>) {
    let session = db.open_session().unwrap();
    for claim in claims {
        db.assert_claim(&session, claim).unwrap();
    }
    db.commit(&session).unwrap();
}

/// `VmRSS` or `VmHWM` of this process, in MiB.
fn memory(what: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find(|line| line.starts_with(what));
    line.and_then(|line| line.split_whitespace().nth(1)?.parse::<u64>().ok())
        .unwrap_or(0)
        / 1024
}

fn build(dir: &Path, projects: u64, claims: u64) {
    for project in 0..projects {
        let db = Database::open(dir.join(format!("p{project}"))).unwrap();
        for from in (0..claims).step_by(500) {
            let to = (from + 500).min(claims);
            write(&db, (from..to).map(|id| claim(id, claims / 3)));
        }
    }
    println!("{projects} databases of {claims} claims");
}

fn options(small: bool, runtime: &EngineRuntime) -> OpenOptions {
    if !small {
        return OpenOptions::default();
    }
    let mut options = OpenOptions {
        runtime: Some(runtime.clone()),
        saved_catalogue: true,
        // For each database.
        index_memory_bytes: Some(4 * MIB),
        ..OpenOptions::default()
    };
    // The other options are about sealed blocks. With the default of 65,536
    // claims a shard, a project of this size would never seal one.
    options.io.hot_segment_seal_threshold = 2048;
    options
}

fn serve(dir: &Path, small: bool) {
    let runtime = EngineRuntime::new(RuntimeOptions {
        block_cache_bytes: Some(128 * MIB),
        ..RuntimeOptions::default()
    })
    .unwrap();
    let mut folders: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.join("meta").exists())
        .collect();
    folders.sort();
    println!("start: {} MiB", memory("VmRSS"));
    let started = Instant::now();
    let dbs: Vec<Database> = folders
        .iter()
        .map(|path| Database::open_with(path, options(small, &runtime)).unwrap())
        .collect();
    let took = started.elapsed();
    println!("{} open: {} MiB, in {took:?}", dbs.len(), memory("VmRSS"));

    let ids = dbs[0].revision_count(NodeId::from_raw(1), ReadView::Live, false);
    assert!(ids > 0);
    let records = 1000;
    let work = |seconds: u64, writes: bool| {
        let (mut reads, mut commits, mut worst) = (0u64, 0u64, Duration::ZERO);
        let until = Instant::now() + Duration::from_secs(seconds);
        while Instant::now() < until {
            let mixed = reads.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let db = &dbs[(mixed >> 40) as usize % dbs.len()];
            let node = NodeId::from_raw(u128::from(mixed % 60_000) + 1);
            std::hint::black_box(db.fetch_latest(node, ReadView::Live));
            std::hint::black_box(db.incident(node, None, None));
            reads += 1;
            if writes && reads % 4 == 0 {
                let began = Instant::now();
                write(db, (0..5).map(|n| claim((mixed + n) % records, records)));
                worst = worst.max(began.elapsed());
                commits += 1;
            }
        }
        (reads, commits, worst)
    };
    let (reads, ..) = work(5, false);
    println!("{reads} reads in 5 s: {} MiB", memory("VmRSS"));
    let (reads, commits, worst) = work(10, true);
    println!(
        "{reads} reads and {commits} commits in 10 s, slowest commit {worst:?}: {} MiB",
        memory("VmRSS")
    );
    let backups = dir.join("backups");
    let _ = std::fs::remove_dir_all(&backups);
    let busy = AtomicBool::new(true);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut worst = Duration::ZERO;
            while busy.load(Ordering::SeqCst) {
                worst = worst.max(work(1, true).2);
            }
            println!("slowest commit while backing up: {worst:?}");
        });
        let (mut paused, mut bytes) = (Duration::ZERO, 0);
        let started = Instant::now();
        for (n, db) in dbs.iter().enumerate() {
            let report = db.backup(backups.join(format!("p{n}"))).unwrap();
            assert!(report.damaged.is_empty());
            paused = paused.max(report.paused);
            bytes += report.bytes;
        }
        println!(
            "backups: {} MiB in {:?}, longest pause {paused:?}",
            bytes / MIB,
            started.elapsed()
        );
        busy.store(false, Ordering::SeqCst);
    });
    std::fs::remove_dir_all(&backups).unwrap();
    println!(
        "at the end: {} MiB, at most {} MiB",
        memory("VmRSS"),
        memory("VmHWM")
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["build", dir, projects, claims] => build(
            Path::new(dir),
            projects.parse().unwrap(),
            claims.parse().unwrap(),
        ),
        ["serve", dir, "plain"] => serve(Path::new(dir), false),
        ["serve", dir, "small"] => serve(Path::new(dir), true),
        _ => eprintln!("build DIR PROJECTS CLAIMS | serve DIR plain|small"),
    }
}
