//! What encryption costs (D-050-91): the same work on a plain and an
//! encrypted database, turn by turn, so that both see the same machine.
//!
//! cargo run --release -p infinite-db --example encryption_cost -- [rounds]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use infinite_db::encryption::{Encryption, MasterKey};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::{Claim, Database, Kind, OpenOptions, ReadView};

const BULK: u128 = 200_000;
const COMMITS: u128 = 1_000;
const READS: u128 = 20_000;

fn claim(id: u128) -> Claim {
    let node = NodeId::from_raw(id.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835));
    // Text that compresses about as far as real records do.
    let payload = format!(
        "{{\"name\":\"member {id}\",\"length\":{},\"note\":\"{:x}\"}}",
        id * 37 % 9_973,
        blake3::hash(&id.to_le_bytes()).to_hex()[..32].len() as u128 * id
    );
    Claim::new(node, RevisionId::ZERO, SpaceId(1), Kind::new("member"))
        .with_payload(payload.into_bytes())
}

fn size(dir: &Path) -> u64 {
    let entries = std::fs::read_dir(dir).unwrap();
    let sizes = entries.map(|entry| {
        let entry = entry.unwrap();
        match entry.file_type().unwrap().is_dir() {
            true => size(&entry.path()),
            false => entry.metadata().unwrap().len(),
        }
    });
    sizes.sum()
}

struct Taken {
    bulk: Duration,
    commit: Duration,
    windowed: Duration,
    open: Duration,
    read: Duration,
    bytes: u64,
}

/// The middle of [`COMMITS`] commits of one claim, a session each.
fn commits(db: &Database, from: u128) -> Duration {
    let mut each = Vec::new();
    for id in from..from + COMMITS {
        let start = Instant::now();
        let session = db.open_session().unwrap();
        db.assert_claim(&session, claim(id)).unwrap();
        db.commit(&session).unwrap();
        drop(session);
        each.push(start.elapsed());
    }
    each.sort_unstable();
    each[each.len() / 2]
}

/// [`commits`] that do not wait for the disk, so that only the work counts.
fn windowed(encryption: Option<Encryption>) -> Duration {
    let dir = tempfile::tempdir_in(".").unwrap();
    let options = OpenOptions {
        encryption,
        durability_window: Some(Duration::from_secs(3600)),
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), options).unwrap();
    let session = db.open_session().unwrap();
    let mut each = Vec::new();
    for id in 0..10 * COMMITS {
        let start = Instant::now();
        db.assert_claim(&session, claim(id)).unwrap();
        db.commit(&session).unwrap();
        each.push(start.elapsed());
    }
    each.sort_unstable();
    each[each.len() / 2]
}

fn run(encryption: Option<Encryption>) -> Taken {
    let dir = tempfile::tempdir_in(".").unwrap();
    let options = OpenOptions {
        encryption: encryption.clone(),
        // Every read below is of a page that is not in memory.
        block_cache_bytes: Some(1),
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), options.clone()).unwrap();
    let session = db.open_session().unwrap();
    let start = Instant::now();
    for chunk in (0..BULK).collect::<Vec<_>>().chunks(5_000) {
        let claims = chunk.iter().map(|id| claim(*id)).collect();
        db.import_claims(&session, claims).unwrap();
        db.commit(&session).unwrap();
    }
    db.seal().unwrap();
    let bulk = start.elapsed();
    drop(session);
    let commit = commits(&db, BULK);
    drop(db);
    let bytes = size(dir.path());
    let start = Instant::now();
    let db = Database::open_with(dir.path(), options).unwrap();
    let open = start.elapsed();
    let start = Instant::now();
    for n in 0..READS {
        let id = claim(n * 7_919 % BULK).id();
        assert!(db.fetch_latest(id, ReadView::Live).is_some());
    }
    Taken {
        bulk,
        commit,
        windowed: windowed(encryption),
        open,
        read: start.elapsed() / READS as u32,
        bytes,
    }
}

fn main() {
    let rounds = std::env::args().nth(1).map_or(5, |n| n.parse().unwrap());
    let key = || Encryption::new(Arc::new(MasterKey::from_bytes([7; 32])));
    let mut taken: [Vec<Taken>; 2] = [Vec::new(), Vec::new()];
    for round in 0..rounds {
        for turn in 0..2 {
            let encrypted = (round + turn) % 2;
            taken[encrypted].push(run((encrypted == 1).then(key)));
        }
    }
    let row = |name: &str, unit: f64, of: &dyn Fn(&Taken) -> f64| {
        let [plain, sealed] = &taken;
        let middle = |runs: &[Taken]| {
            let mut all: Vec<f64> = runs.iter().map(of).collect();
            all.sort_by(f64::total_cmp);
            (
                all[all.len() / 2] * unit,
                all[0] * unit,
                all[all.len() - 1] * unit,
            )
        };
        let ((p, p0, p1), (s, s0, s1)) = (middle(plain), middle(sealed));
        println!(
            "{name:<28} {p:>9.1} ({p0:.1} to {p1:.1})  {s:>9.1} ({s0:.1} to {s1:.1})  {:+.1}%",
            (s / p - 1.0) * 100.0
        );
    };
    println!("{:<28} plain, middle of {rounds}; encrypted; change", "");
    row("import 200,000 claims, ms", 1e3, &|t| t.bulk.as_secs_f64());
    row("commit one claim, us", 1e6, &|t| t.commit.as_secs_f64());
    row("the same, not waiting, us", 1e6, &|t| {
        t.windowed.as_secs_f64()
    });
    row("open, ms", 1e3, &|t| t.open.as_secs_f64());
    row("read a page from disk, us", 1e6, &|t| t.read.as_secs_f64());
    row("size on disk, KB", 1e-3, &|t| t.bytes as f64);
}
