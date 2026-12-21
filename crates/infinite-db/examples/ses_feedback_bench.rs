//! SES-shaped bench: the rows of SES's `ledger_bench` (docs/feedback.md,
//! "Measurements"), run against this tree so each feedback entry can be
//! checked without the SES repository.
//!
//! `cargo run -p infinite-db --release --example ses_feedback_bench`
//!
//! SES applies each command in its own session (F-1), so the "apply" rows
//! open a session, assert, commit, and drop it. The "long-lived" rows reuse
//! one session, which is what the in-crate F-11 numbers measured.

use std::time::{Duration, Instant};

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Polarity, Role};
use infinite_db::{
    Claim, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId, TagId, TagSet,
    VersionVector,
};

const RECORDS: SpaceId = SpaceId(21);
const LINKS: SpaceId = SpaceId(1000);

fn node(id: u128, scope: SpaceId, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        scope,
        Kind::new("record"),
    )
    .with_payload(payload)
}

fn link(id: u128, kind: &str, ends: &[u128]) -> Claim {
    let endpoints = ends
        .iter()
        .enumerate()
        .map(|(at, end)| {
            let polarity = if at == 0 {
                Polarity::Tail
            } else {
                Polarity::Head
            };
            Endpoint::new(
                Role::new(if at == 0 { "item" } else { "in" }),
                NodeId::from_raw(*end),
            )
            .with_polarity(polarity)
        })
        .collect();
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        LINKS,
        Kind::new(kind),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(endpoints)
}

fn payload() -> Vec<u8> {
    vec![7; 200]
}

struct Row {
    name: &'static str,
    samples: Vec<Duration>,
}

fn p50(samples: &mut [Duration]) -> Duration {
    samples.sort();
    samples[samples.len() / 2]
}

fn show(rows: &mut [Row]) {
    println!("| Operation | p50 | mean | n |");
    println!("| --- | --- | --- | --- |");
    for row in rows {
        let n = row.samples.len();
        let mean = row.samples.iter().sum::<Duration>() / n as u32;
        let median = p50(&mut row.samples);
        println!("| {} | {:?} | {:?} | {} |", row.name, median, mean, n);
    }
}

fn time<T>(f: impl FnOnce() -> T) -> (T, Duration) {
    let started = Instant::now();
    let out = f();
    (out, started.elapsed())
}

fn apply(db: &InfiniteDb, claims: Vec<Claim>) -> Duration {
    let started = Instant::now();
    let session = db.open_session().unwrap();
    db.assert_claims(&session, claims).unwrap();
    db.commit(&session).unwrap();
    drop(session);
    started.elapsed()
}

fn main() {
    let dir = tempfile::tempdir().unwrap();
    let mut rows = Vec::new();
    let window = std::env::var("DURABILITY_WINDOW_MS")
        .ok()
        .map(|ms| Duration::from_millis(ms.parse().unwrap()));
    let options = OpenOptions {
        durability_window: window,
        ..OpenOptions::default()
    };

    let (db, opened) = time(|| InfiniteDb::open_with(dir.path(), options.clone()).unwrap());
    rows.push(Row {
        name: "open empty ledger",
        samples: vec![opened],
    });

    let mut next = 1u128;
    let mut fresh = || {
        next += 1;
        next
    };

    // apply rows: one session per command, as SES does.
    let samples = (0..200)
        .map(|_| apply(&db, vec![node(fresh(), RECORDS, payload())]))
        .collect();
    rows.push(Row {
        name: "apply: put one node (session per apply)",
        samples,
    });

    let ends: Vec<u128> = (0..3).map(|_| fresh()).collect();
    apply(
        &db,
        ends.iter()
            .map(|id| node(*id, RECORDS, payload()))
            .collect(),
    );
    let samples = (0..200)
        .map(|_| apply(&db, vec![link(fresh(), "code.contains", &ends)]))
        .collect();
    rows.push(Row {
        name: "apply: link a 3-way hyperedge",
        samples,
    });

    let long = fresh();
    for n in 0..400u16 {
        let _ = n;
        apply(&db, vec![node(long, RECORDS, payload())]);
    }
    let samples = (0..100)
        .map(|_| {
            let started = Instant::now();
            let session = db.open_session().unwrap();
            let latest = db
                .fetch_latest(NodeId::from_raw(long), ReadView::Live)
                .unwrap();
            assert!(!latest.tombstone());
            db.assert_claim(&session, node(long, RECORDS, payload()))
                .unwrap();
            db.commit(&session).unwrap();
            drop(session);
            started.elapsed()
        })
        .collect();
    rows.push(Row {
        name: "apply: expect + put, 400+ revisions",
        samples,
    });

    let session = db.open_session().unwrap();
    let samples = (0..200)
        .map(|_| {
            db.assert_claim(&session, node(fresh(), RECORDS, payload()))
                .unwrap();
            time(|| db.commit(&session).unwrap()).1
        })
        .collect();
    rows.push(Row {
        name: "commit: put one node (long-lived session)",
        samples,
    });
    drop(session);

    let samples = (0..1000)
        .map(|_| {
            time(|| {
                db.fetch_latest(NodeId::from_raw(long), ReadView::Live)
                    .unwrap()
            })
            .1
        })
        .collect();
    rows.push(Row {
        name: "get (fetch_latest, 400+ revisions)",
        samples,
    });
    let samples = (0..1000)
        .map(|_| time(|| db.revision_count(NodeId::from_raw(long), ReadView::Live, true)).1)
        .collect();
    rows.push(Row {
        name: "version (revision_count)",
        samples,
    });

    let samples = (0..1000)
        .map(|_| {
            time(|| {
                db.incident(NodeId::from_raw(ends[0]), None, None, ReadView::Live)
                    .unwrap()
            })
            .1
        })
        .collect();
    rows.push(Row {
        name: "edges_at, hub with 200 edges",
        samples,
    });

    // A hub with 2,300 edges of four kinds; read one kind (F-12).
    let hub = fresh();
    apply(&db, vec![node(hub, RECORDS, payload())]);
    let kinds = ["value.of", "calc.input", "code.adopts", "time.entry"];
    let mut batch = Vec::new();
    for i in 0..2300usize {
        let other = fresh();
        batch.push(node(other, RECORDS, payload()));
        batch.push(link(fresh(), kinds[i % 4], &[other, hub]));
    }
    apply(&db, batch);
    let only = Kind::new("calc.input");
    let samples = (0..300)
        .map(|_| {
            time(|| {
                let rows = db
                    .incident(NodeId::from_raw(hub), None, Some(&only), ReadView::Live)
                    .unwrap();
                assert_eq!(rows.len(), 575);
            })
            .1
        })
        .collect();
    rows.push(Row {
        name: "edges_at, one of 4 kinds on a 2,300-edge hub",
        samples,
    });
    let samples = (0..300)
        .map(|_| {
            time(|| {
                db.incident(NodeId::from_raw(hub), None, None, ReadView::Live)
                    .unwrap()
            })
            .1
        })
        .collect();
    rows.push(Row {
        name: "edges_at, all kinds on a 2,300-edge hub",
        samples,
    });

    // list 300 (F-3/F-13).
    let space300 = SpaceId(300);
    apply(
        &db,
        (0..300)
            .map(|_| node(fresh(), space300, payload()))
            .collect(),
    );
    let samples = (0..300)
        .map(|_| {
            time(|| {
                let ids = db.live_ids(space300, None, ReadView::Live);
                assert_eq!(ids.len(), 300);
                for id in ids {
                    db.fetch_latest(id, ReadView::Live).unwrap();
                }
            })
            .1
        })
        .collect();
    rows.push(Row {
        name: "list 300 (live_ids + fetch_latest)",
        samples,
    });

    // list of one record, ledger now ~8,000 claims (F-13).
    let one = SpaceId(7);
    let mut tags = TagSet::new();
    tags.insert(TagId(16), 42);
    apply(&db, vec![node(fresh(), one, payload()).with_tags(tags)]);
    let samples = (0..1000)
        .map(|_| time(|| assert_eq!(db.live_ids(one, None, ReadView::Live).len(), 1)).1)
        .collect();
    rows.push(Row {
        name: "list of one record in ~8,000 claims (live_ids)",
        samples,
    });
    let samples = (0..1000)
        .map(|_| {
            time(|| {
                assert_eq!(
                    db.find_by_tag(one, None, TagId(16), 42, ReadView::Live)
                        .len(),
                    1
                )
            })
            .1
        })
        .collect();
    rows.push(Row {
        name: "find_tag (find_by_tag)",
        samples,
    });

    let samples = (0..1000).map(|_| time(|| db.read().cut()).1).collect();
    rows.push(Row {
        name: "pinned: take a cut (read().cut(), F-16)",
        samples,
    });
    let samples = (0..200)
        .map(|_| {
            apply(&db, vec![node(fresh(), RECORDS, payload())]);
            time(|| db.seal(Duration::from_secs(10)).unwrap()).1
        })
        .collect();
    rows.push(Row {
        name: "seal right after an apply (F-16)",
        samples,
    });
    let samples = (0..1000)
        .map(|_| time(|| db.last_commit(RECORDS).unwrap()).1)
        .collect();
    rows.push(Row {
        name: "last_commit of a scope (F-14)",
        samples,
    });
    let mut cursor = VersionVector::default();
    let mut samples = Vec::new();
    loop {
        let (more, took) = time(|| {
            let mut stream = db.subscribe(&cursor).unwrap();
            stream.next_chunk(1000);
            cursor = stream.cursor();
            stream.remaining() > 0
        });
        samples.push(took);
        if !more {
            break;
        }
    }
    rows.push(Row {
        name: "feed catch-up, one page of 1,000 (F-15)",
        samples,
    });

    let cut = db.seal(Duration::from_secs(10)).unwrap();
    let samples = (0..1000)
        .map(|_| time(|| assert_eq!(db.live_ids(one, None, ReadView::Sealed(&cut)).len(), 1)).1)
        .collect();
    rows.push(Row {
        name: "sealed live_ids of one record",
        samples,
    });
    let samples = (0..1000)
        .map(|_| {
            time(|| {
                db.fetch_latest(NodeId::from_raw(long), ReadView::Sealed(&cut))
                    .unwrap()
            })
            .1
        })
        .collect();
    rows.push(Row {
        name: "sealed fetch_latest, 400+ revisions",
        samples,
    });

    let samples = vec![apply(
        &db,
        (0..5000)
            .map(|_| node(fresh(), RECORDS, payload()))
            .collect(),
    )];
    rows.push(Row {
        name: "apply: 5,000 puts in one command",
        samples,
    });

    let total = db.live_ids(RECORDS, None, ReadView::Live).len()
        + db.live_ids(LINKS, None, ReadView::Live).len();
    drop(db);
    let (db, reopened) = time(|| InfiniteDb::open_with(dir.path(), options.clone()).unwrap());
    rows.push(Row {
        name: "reopen",
        samples: vec![reopened],
    });
    let after = db.live_ids(RECORDS, None, ReadView::Live).len()
        + db.live_ids(LINKS, None, ReadView::Live).len();
    assert_eq!(total, after, "reopen lost live ids");

    let sessions = std::fs::read_dir(dir.path().join("sessions"))
        .map(|entries| entries.count())
        .unwrap_or(0);
    println!("live ids at reopen: {total}; files left in sessions/: {sessions}");
    show(&mut rows);
}
