//! 0.4.1 parallel baseline for INV-PARALLEL-SCALING (P2).
//!
//! (a) N sessions writing unrelated records, one space per session.
//! (b) N sessions writing into one space, clustered points.
//! (c) frame-query p50/p99 while (a) runs. Printed, not a criterion statistic.
//! (d) hyperedge inserts whose endpoints are far apart.
//! (e) bulk import of a small IFC-shaped set: members, connections, placements.

use std::collections::BTreeMap;
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput};
use infinite_db::infinitedb_core::address::{DimensionVector, RevisionId, SpaceId};
use infinite_db::infinitedb_core::hyperedge::{
    Directionality, EndpointPolarity, EndpointRef, EndpointRole, Hyperedge, HyperedgeId,
    HyperedgeKind,
};
use infinite_db::infinitedb_core::space::SpaceConfig;
use infinite_db::{
    AssertionScope, FrameQuery, FrameQueryOptions, FrameRegisterRequest, ImportBudget,
    InfiniteDb, OpenOptions, WriteSession,
};

const PER_SESSION: u32 = 48;

fn session_counts() -> Vec<usize> {
    let mut ns = vec![1usize, 2, 4, 8];
    let n = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(8);
    if !ns.contains(&n) {
        ns.push(n);
    }
    ns
}

fn open_db() -> (InfiniteDb, tempfile::TempDir) {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let db = OpenOptions::default()
        .open(dir.path())
        .expect("open");
    (db, dir)
}

fn register(db: &InfiniteDb, id: u64, name: &str, dims: usize, bits: u32) {
    db.register_space(
        SpaceConfig::new(SpaceId(id), name, dims).with_bits_per_dim(bits),
    )
    .expect("register space");
}

fn commit_session(db: &InfiniteDb, session: &WriteSession) {
    let durable = db.sync_session_wal(session).expect("sync session wal");
    if session.has_pending_intent() {
        db.commit_session_intent(session, &durable)
            .expect("commit session intent");
    }
}

fn spread_point(i: u32) -> DimensionVector {
    DimensionVector::new(vec![i % 256, (i / 256) % 256])
}

fn clustered_point(i: u32) -> DimensionVector {
    DimensionVector::new(vec![i % 4, (i / 4) % 4])
}

fn prepare_sessions(n: usize, one_space: bool) -> (Arc<InfiniteDb>, tempfile::TempDir) {
    let (db, dir) = open_db();
    if one_space {
        register(&db, 1, "hot", 2, 8);
    } else {
        for s in 0..n {
            register(&db, (s as u64) + 1, &format!("s{s}"), 2, 8);
        }
    }
    (Arc::new(db), dir)
}

fn run_sessions(db: &Arc<InfiniteDb>, n: usize, one_space: bool) {
    let mut handles = Vec::with_capacity(n);
    for s in 0..n {
        let db = Arc::clone(db);
        handles.push(thread::spawn(move || {
            let session = db.open_session();
            let space = if one_space {
                SpaceId(1)
            } else {
                SpaceId((s as u64) + 1)
            };
            for i in 0..PER_SESSION {
                let point = if one_space {
                    // Separate sessions must not all overwrite one address.
                    clustered_point(s as u32 * PER_SESSION + i)
                } else {
                    spread_point(i)
                };
                db.insert_with_session(&session, space, point, vec![s as u8])
                    .expect("insert");
            }
            commit_session(&db, &session);
        }));
    }
    for handle in handles {
        handle.join().expect("writer thread");
    }
    black_box(db);
}

fn node(space: SpaceId, x: u32, y: u32) -> EndpointRef {
    EndpointRef::new(
        EndpointRole::new("n"),
        space,
        DimensionVector::new(vec![x, y]),
    )
}

fn node3(space: SpaceId, x: u32, y: u32, z: u32) -> EndpointRef {
    EndpointRef::new(
        EndpointRole::new("n"),
        space,
        DimensionVector::new(vec![x, y, z]),
    )
}

fn directed(id: u64, kind: &str, tail: EndpointRef, head: EndpointRef) -> Hyperedge {
    Hyperedge {
        id: HyperedgeId(id),
        kind: HyperedgeKind::new(kind),
        endpoints: vec![
            tail.with_polarity(EndpointPolarity::Tail),
            head.with_polarity(EndpointPolarity::Head),
        ],
        weight_milli: None,
        metadata: BTreeMap::new(),
        valid_from: RevisionId::ZERO,
        valid_to: None,
        directionality: Directionality::Directed,
        authoring_frame: None,
        computation: None,
    }
}

fn bench_sessions(c: &mut Criterion, label: &str, one_space: bool) {
    let mut group = c.benchmark_group(label);
    for n in session_counts() {
        group.throughput(Throughput::Elements((n as u64) * (PER_SESSION as u64)));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            b.iter_batched(
                || prepare_sessions(n, one_space),
                |(db, _dir)| run_sessions(&db, n, one_space),
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

fn bench_distant_hyperedges(c: &mut Criterion) {
    let mut group = c.benchmark_group("distant_hyperedges");
    const EDGES: u64 = 64;
    group.throughput(Throughput::Elements(EDGES));
    group.bench_function("opposite_corners", |b| {
        b.iter_batched(
            || {
                let (db, dir) = open_db();
                register(&db, 1, "entities", 2, 16);
                register(&db, 2, "edges", 2, 16);
                (db, dir)
            },
            |(db, _dir)| {
                let session = db.open_session();
                for id in 1..=EDGES {
                    let edge = directed(
                        id,
                        "beam.bears_on",
                        node(SpaceId(1), 0, 0),
                        node(SpaceId(1), 65_000, 65_000),
                    );
                    db.insert_hyperedge_with_session(&session, SpaceId(2), edge)
                        .expect("hyperedge");
                }
                commit_session(&db, &session);
                black_box(db);
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn bench_ifc_import(c: &mut Criterion) {
    let mut group = c.benchmark_group("ifc_shaped_import");
    const MEMBERS: u32 = 64;
    const CONNECTIONS: u64 = 48;
    group.throughput(Throughput::Elements(
        (MEMBERS as u64) + CONNECTIONS + CONNECTIONS,
    ));
    group.bench_function("members_connections_placements", |b| {
        b.iter_batched(
            || {
                let (db, dir) = open_db();
                register(&db, 1, "members", 3, 8);
                register(&db, 2, "connections", 2, 8);
                (db, dir)
            },
            |(db, _dir)| {
                let session = db.open_session();
                for i in 0..MEMBERS {
                    db.insert_with_session(
                        &session,
                        SpaceId(1),
                        DimensionVector::new(vec![i % 256, (i / 16) % 256, i % 32]),
                        vec![1],
                    )
                    .expect("member");
                }
                commit_session(&db, &session);
                let budget = ImportBudget {
                    max_errors: 1,
                    sample_every: 10_000,
                };
                let mut connections = db
                    .begin_hyperedge_import(SpaceId(2), budget)
                    .expect("begin connections");
                let mut placements = db
                    .begin_hyperedge_import(SpaceId(2), budget)
                    .expect("begin placements");
                for id in 1..=CONNECTIONS {
                    let a = (id as u32) % MEMBERS;
                    let b = (a + 7) % MEMBERS;
                    connections
                        .push(directed(
                            id,
                            "connection",
                            node3(SpaceId(1), a, 0, 0),
                            node3(SpaceId(1), b, 1, 0),
                        ))
                        .expect("queue connection");
                    placements
                        .push(directed(
                            1_000 + id,
                            "place",
                            node3(SpaceId(1), 0, 0, 0),
                            node3(SpaceId(1), a, 0, 0),
                        ))
                        .expect("queue place");
                }
                db.commit_hyperedge_import(connections).expect("commit connections");
                db.commit_hyperedge_import(placements).expect("commit placements");
                black_box(db);
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn percentile(sorted: &[u128], pct: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Seed a frame of hyperedges, then sample query latency while N sessions write
/// unrelated records in other spaces.
fn probe_frame_readers() {
    let n = std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(8);
    let (db, _dir) = open_db();
    register(&db, 1, "edges", 2, 8);
    for s in 0..n {
        register(&db, 100 + s as u64, &format!("w{s}"), 2, 8);
    }
    let edge_space = SpaceId(1);
    for id in 1..=64u64 {
        let edge = directed(
            id,
            "member",
            node(edge_space, (id as u32) % 200, 1),
            node(edge_space, (id as u32) % 200, 2),
        );
        db.insert_hyperedge(edge_space, edge).expect("seed edge");
    }
    db.sync().expect("sync seed");
    let frame = db
        .register_frame(FrameRegisterRequest {
            id: None,
            name: "baseline".into(),
            assertion_scope: AssertionScope::Spaces(vec![edge_space]),
            judgment_overlay: Vec::new(),
            default_as_of: None,
        })
        .expect("frame");
    let db = Arc::new(db);
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for s in 0..n {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        writers.push(thread::spawn(move || {
            let session = db.open_session();
            let space = SpaceId(100 + s as u64);
            let mut i = 0u32;
            while !stop.load(Ordering::Relaxed) {
                db.insert_with_session(&session, space, spread_point(i % 256), vec![1])
                    .expect("writer insert");
                i = i.wrapping_add(1);
                if i % 32 == 0 {
                    commit_session(&db, &session);
                }
            }
            commit_session(&db, &session);
        }));
    }
    // Let writers reach the WAL before the first sample.
    thread::sleep(Duration::from_millis(50));
    let mut samples = Vec::with_capacity(200);
    let probe_for = Duration::from_millis(1500);
    let probe_started = Instant::now();
    while probe_started.elapsed() < probe_for {
        let q = FrameQuery {
            frame_id: frame.id,
            testimony_space: edge_space,
            min: DimensionVector::new(vec![0, 0]),
            max: DimensionVector::new(vec![255, 255]),
            as_of: None,
            version_vector: None,
            options: FrameQueryOptions::default(),
        };
        let t0 = Instant::now();
        let rows = db.query_hyperedges_in_frame(q).expect("frame query");
        let us = t0.elapsed().as_micros();
        black_box(rows);
        samples.push(us);
    }
    stop.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.join().expect("writer");
    }
    samples.sort_unstable();
    println!(
        "BASELINE frame_query_while_writers n={n} samples={} p50_us={} p99_us={}",
        samples.len(),
        percentile(&samples, 0.50),
        percentile(&samples, 0.99)
    );
}

fn main() {
    probe_frame_readers();
    let mut c = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(4));
    bench_sessions(&mut c, "unrelated_sessions", false);
    bench_sessions(&mut c, "one_space_sessions", true);
    bench_distant_hyperedges(&mut c);
    bench_ifc_import(&mut c);
    c.final_summary();
}
