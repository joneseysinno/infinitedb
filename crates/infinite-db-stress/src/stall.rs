//! Where do slow commits come from? Load, then commit one claim at a time
//! and name every commit that took over 20 ms, under different options.

use std::time::Instant;

use infinite_db::{InfiniteDb, OpenOptions};

use crate::util::*;

pub fn run(size: usize) {
    let plain = OpenOptions::default();
    let cases = [
        ("defaults", plain.clone()),
        (
            "no checkpoints by count",
            OpenOptions {
                checkpoint_commits: 1 << 40,
                ..plain.clone()
            },
        ),
        (
            "one shard",
            OpenOptions {
                shard_count: 1,
                ..plain.clone()
            },
        ),
        (
            "64 shards",
            OpenOptions {
                shard_count: 64,
                ..plain.clone()
            },
        ),
        (
            "64 MiB budget",
            OpenOptions {
                memory_budget: Some(64 << 20),
                ..plain
            },
        ),
    ];
    for (what, options) in cases {
        let dir = tempfile::tempdir().unwrap();
        let db = InfiniteDb::open_with(dir.path(), options).unwrap();
        load(&db, (0..size as u128).map(node).collect(), 2000);
        let start = Instant::now();
        let mut slow = Vec::new();
        let mut times = Vec::new();
        for i in 0..4000u128 {
            let took = ms(|| {
                let session = db.open_session().unwrap();
                db.assert_claim(&session, node(i * 7919 % size as u128))
                    .unwrap();
                db.commit(&session).unwrap();
            });
            if took > 20.0 {
                slow.push(format!("#{i} {took:.0}ms"));
            }
            times.push(took);
        }
        println!(
            "{what:<26} {size} claims, 4,000 commits in {:.1} s, p50 {:.2} p99 {:.2} max {:.0} ms, over 20 ms: {}",
            start.elapsed().as_secs_f64(),
            percentile(&mut times, 0.5),
            percentile(&mut times, 0.99),
            percentile(&mut times, 1.0),
            slow.join(" ")
        );
    }
}

/// Do the freezes keep growing? One writer, `count` commits, with a session
/// each (as SES writes) or one session for all.
pub fn grow(count: usize) {
    for each in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let db = InfiniteDb::open(dir.path()).unwrap();
        let kept = load(&db, (0..50_000).map(node).collect(), 2000);
        let start = Instant::now();
        let mut slow = Vec::new();
        for i in 0..count as u128 {
            let took = ms(|| {
                let own = each.then(|| db.open_session().unwrap());
                let session = own.as_ref().unwrap_or(&kept);
                db.assert_claim(session, node(i * 7919 % 50_000)).unwrap();
                db.commit(session).unwrap();
            });
            if took > 20.0 {
                slow.push(format!(
                    "{:.1}s: {took:.0}ms",
                    start.elapsed().as_secs_f64()
                ));
            }
        }
        let how = if each {
            "a session per commit"
        } else {
            "one session"
        };
        println!(
            "{how}: {count} commits in {:.0} s, freezes at {}",
            start.elapsed().as_secs_f64(),
            slow.join(", ")
        );
    }
}
