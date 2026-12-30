//! Large batches at once, and files put where they do not belong.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use infinite_db::{InfiniteDb, OpenOptions, ReadView};

use crate::util::*;

/// Commits and lookups of four ordinary users until `stop`, in ms.
fn users(db: &InfiniteDb, stop: &AtomicBool, from: u128) -> (Vec<f64>, Vec<f64>) {
    let all = std::thread::scope(|scope| {
        let users: Vec<_> = (0..4u128)
            .map(|user| {
                scope.spawn(move || {
                    let (mut saves, mut reads) = (Vec::new(), Vec::new());
                    let mut turn = 0;
                    while !stop.load(Relaxed) {
                        let raw = from + user * 1_000_000 + turn;
                        saves.push(ms(|| {
                            let session = db.open_session().unwrap();
                            db.assert_claims(&session, vec![node(raw)]).unwrap();
                            db.commit(&session).unwrap();
                        }));
                        reads.push(ms(|| {
                            assert!(db.fetch_latest(id(raw), ReadView::Live).is_some());
                        }));
                        turn += 1;
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    (saves, reads)
                })
            })
            .collect();
        users
            .into_iter()
            .map(|user| user.join().unwrap())
            .collect::<Vec<_>>()
    });
    let (saves, reads): (Vec<_>, Vec<_>) = all.into_iter().unzip();
    (saves.concat(), reads.concat())
}

fn show(what: &str, (mut saves, mut reads): (Vec<f64>, Vec<f64>)) -> usize {
    println!(
        "  {what:<30} saves p50 {:.1} p99 {:.1} max {:.0} ms ({}), lookups p99 {:.2} max {:.1} ms",
        percentile(&mut saves, 0.5),
        percentile(&mut saves, 0.99),
        percentile(&mut saves, 1.0),
        saves.len(),
        percentile(&mut reads, 0.99),
        percentile(&mut reads, 1.0),
    );
    saves.len()
}

/// `n` claims in commits of `size` while four people work.
pub fn run(n: u128, size: usize) {
    println!("\n# batch: {n} claims, {size} to a commit");
    let dir = tempfile::tempdir().unwrap();
    let small = std::env::var_os("SMALL").is_some();
    let options = || {
        let mut options = OpenOptions::default();
        if small {
            options.io.hot_segment_seal_threshold = 2048;
            options.memory_budget = Some(64 << 20);
            options.saved_catalogue = true;
        }
        options
    };
    let db = InfiniteDb::open_with(dir.path(), options()).unwrap();
    let stop = AtomicBool::new(false);
    let mut small_ones = std::thread::scope(|scope| {
        let quiet = scope.spawn(|| users(&db, &stop, 10 * BIG));
        std::thread::sleep(Duration::from_secs(3));
        stop.store(true, Relaxed);
        show("nobody loads anything", quiet.join().unwrap())
    });
    stop.store(false, Relaxed);
    let before = rss_mib();
    small_ones += std::thread::scope(|scope| {
        let busy = scope.spawn(|| users(&db, &stop, 20 * BIG));
        let (mut slowest, started) = (0f64, Instant::now());
        let session = db.open_session().unwrap();
        let mut at = 0;
        while at < n {
            let next = (at + size as u128).min(n);
            db.assert_claims(&session, (at..next).map(node).collect())
                .unwrap();
            slowest = slowest.max(ms(|| db.commit(&session).unwrap()));
            at = next;
        }
        println!(
            "  loaded in {:.1} s, slowest commit {slowest:.0} ms, memory {before:.0} -> {:.0} MiB",
            started.elapsed().as_secs_f64(),
            rss_mib()
        );
        stop.store(true, Relaxed);
        show("during the load", busy.join().unwrap())
    });
    drop(db);
    let (took, db) = time(|| InfiniteDb::open_with(dir.path(), options()).unwrap());
    let found = db.live_ids(S, None, ReadView::Live).len();
    let wanted = n as usize + small_ones;
    let changed = (0..n)
        .step_by(97)
        .filter(|raw| {
            db.fetch_latest(id(*raw), ReadView::Live)
                .is_none_or(|claim| claim.payload() != [7; 64])
        })
        .count();
    println!(
        "  reopened in {took:.0} ms: {found} of {wanted} claims{}",
        if found == wanted && changed == 0 {
            ", all there".to_string()
        } else {
            format!(", BAD ({changed} changed)")
        }
    );
}

/// Put each kind of file of one database into another and see what is said.
pub fn swap() {
    println!("\n# swap: a file of company B in company A's folder");
    let build = |text: &str| {
        let dir = tempfile::tempdir().unwrap();
        let mut options = OpenOptions::default();
        options.io.hot_segment_seal_threshold = 50;
        let db = InfiniteDb::open_with(dir.path(), options).unwrap();
        // 100 claims a shard, sealed in two blocks, and 5 that stay in its log.
        for turn in 0..21u128 {
            let session = db.open_session().unwrap();
            let claims = (0..40)
                .map(|at| node(turn * 40 + at).with_payload(text.as_bytes().to_vec()))
                .collect();
            db.assert_claims(&session, claims).unwrap();
            db.commit(&session).unwrap();
        }
        drop(db);
        dir
    };
    let (a, b) = (build("company A"), build("company B"));
    let mut names = Vec::new();
    crate::breaks::files(b.path(), &mut names);
    let mut table = std::collections::BTreeMap::<(String, String), usize>::new();
    for from in names {
        let name = from.strip_prefix(b.path()).unwrap();
        let world = tempfile::tempdir().unwrap();
        crate::breaks::copy(a.path(), world.path());
        let to = world.path().join(name);
        let there = to.exists();
        std::fs::copy(&from, &to).unwrap();
        let said = match InfiniteDb::open(world.path()) {
            Err(err) => format!(
                "refused: {}",
                err.to_string().chars().take(70).collect::<String>()
            ),
            Ok(db) => {
                let mut theirs = 0;
                let mut ours = 0;
                for raw in 0..840 {
                    for claim in db.fetch(id(raw), ReadView::Live) {
                        match claim.payload() {
                            b"company B" => theirs += 1,
                            _ => ours += 1,
                        }
                    }
                }
                let aside = db.inner().quarantined_blocks().len();
                match (theirs, ours) {
                    (0, 840) => "opens, all of A's and none of B's".into(),
                    (0, _) => format!("opens, some of A's gone, {aside} blocks set aside"),
                    _ => format!("SHOWS B's claims, {aside} blocks set aside"),
                }
            }
        };
        let digits = |c: char| c.is_ascii_digit();
        let kind = name.to_string_lossy().replace(digits, "#");
        let kind = if there {
            kind
        } else {
            format!("{kind} (new name)")
        };
        *table.entry((kind, said)).or_default() += 1;
    }
    for ((kind, said), count) in table {
        println!("  {kind:<34} {count:>3} x {said}");
    }
}
