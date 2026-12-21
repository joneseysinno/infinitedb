//! Write and read timings for one cut of an IFC file.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use infinite_db::kind::Polarity;
use infinite_db::{Claim, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, ReverseIndex};

use crate::model::{Converter, Cut, Model, SCOPE_RESOURCE, SCOPE_ROOTED, TAG_STEP, TAG_STOREY};
use crate::stats::{
    Json, Rng, Summary, dir_bytes, fmt_bytes, fmt_d, fmt_rate, ms, per_sec, reset_peak_rss, rss,
};

#[derive(Debug, Clone)]
pub struct Options {
    pub sessions: usize,
    pub batch: usize,
    pub shards: usize,
    pub checkpoint_commits: u64,
    /// Point reads per read test.
    pub samples: usize,
    pub read_threads: usize,
    pub workdir: Option<PathBuf>,
    pub skip_reads: bool,
    /// Convert each batch just before it is written (`--stream`).
    pub stream: bool,
    /// Load through `Database::ingest` (`--ingest`).
    pub ingest: bool,
    /// Commit an index recipe before loading (`--declare`, D-050-56).
    pub declare: bool,
    /// Commit it after loading instead (`--declare-after`, D-050-57).
    pub declare_after: bool,
    /// `IngestOptions::target_commit` in ms (`--ingest-target`).
    pub ingest_target_ms: u64,
    /// `OpenOptions::memory_budget` (`--memory-budget`).
    pub memory_budget: Option<u64>,
    /// `OpenOptions::index_memory_bytes` (`--index-memory`, D-050-58).
    pub index_memory: Option<u64>,
    /// Shard I/O threads; 0 = the engine's default.
    pub io_threads: usize,
    pub reverse_index: ReverseIndex,
    /// Decoded sealed-block budget in bytes; `None` keeps every block.
    pub block_cache: Option<u64>,
    /// Incidence partitions; 0 = one per CPU.
    pub index_partitions: usize,
    /// Durability window in ms (D-050-52); `None` syncs every commit.
    pub durability_window_ms: Option<u64>,
    /// `--plain-blocks`: write uncompressed blocks (D-050-63).
    pub plain_blocks: bool,
}

impl Options {
    pub fn open_options(&self) -> OpenOptions {
        OpenOptions {
            shard_count: self.shards.max(1),
            checkpoint_commits: self.checkpoint_commits,
            reverse_index: self.reverse_index.clone(),
            block_cache_bytes: self.block_cache,
            index_partitions: self.index_partitions,
            durability_window: self.durability_window_ms.map(Duration::from_millis),
            io_threads: self.io_threads,
            memory_budget: self.memory_budget,
            index_memory_bytes: self.index_memory,
            block_compression: self.plain_blocks.then_some(false),
            ..OpenOptions::default()
        }
    }
}

/// One writer thread's assert times and (start, commit time) pairs.
type WriterTimes = (Vec<Duration>, Vec<(Instant, Duration)>);

pub struct ReadResult {
    pub name: String,
    pub summary: Summary,
    /// What came back, e.g. "rows=812" or "misses=0".
    pub note: String,
}

pub struct CutResult {
    pub label: String,
    pub sessions: usize,
    pub claims: usize,
    pub source_bytes: u64,
    pub payload_bytes: u64,
    pub endpoints: usize,
    pub convert: Duration,
    pub assert: Summary,
    pub commit: Summary,
    /// Median commit in the first and last tenth of the ingest, in commit
    /// order: a flat ledger keeps these close.
    pub commit_early: Duration,
    pub commit_late: Duration,
    pub ingest_wall: Duration,
    pub index_catch_up: Duration,
    pub disk_bytes: u64,
    pub rss_growth: u64,
    pub peak_rss: u64,
    pub reads: Vec<ReadResult>,
    pub close: Duration,
    pub reopen: Duration,
    pub reopen_ok: bool,
    pub roundtrip_ok: Option<bool>,
}

pub fn run_cut(model: &Model, cut: &Cut, opts: &Options) -> Result<CutResult, String> {
    let indices = model.select(cut)?;
    if indices.is_empty() {
        return Err(format!("cut {} selects nothing", cut.label()));
    }
    let started = Instant::now();
    // Streamed: each writer converts its own chunk just before it writes,
    // so no full claim list exists while the database fills.
    let mut claims = if opts.stream {
        Vec::new()
    } else {
        Converter::new(model).claims(&indices)
    };
    let convert = started.elapsed();
    let source_bytes: u64 = indices
        .iter()
        .map(|&i| model.entities()[i].source_bytes() as u64)
        .sum();

    let dir = match &opts.workdir {
        Some(root) => tempfile::tempdir_in(root),
        None => tempfile::tempdir(),
    }
    .map_err(|e| format!("tempdir: {e}"))?;

    let (rss_before, _) = rss();
    reset_peak_rss();
    let db = InfiniteDb::open_with(dir.path(), opts.open_options())
        .map_err(|e| format!("open: {e:?}"))?;
    if opts.declare {
        declare(&db, model)?;
    }

    // ---- writes ----
    let chunks: Vec<&[Claim]> = claims.chunks(opts.batch.max(1)).collect();
    let index_chunks: Vec<&[usize]> = indices.chunks(opts.batch.max(1)).collect();
    let next = AtomicUsize::new(0);
    let wall = Instant::now();
    let per_thread: Vec<Result<WriterTimes, String>> = if opts.ingest {
        // One producer converts batch by batch; the engine sizes the commits.
        let mut converter = Converter::new(model);
        let stream = index_chunks.iter().flat_map(|at| converter.claims(at));
        let report = db
            .inner()
            .ingest(
                stream,
                infinite_db::IngestOptions {
                    lanes: opts.sessions.max(1),
                    target_commit: Duration::from_millis(opts.ingest_target_ms),
                    ..infinite_db::IngestOptions::default()
                },
            )
            .map_err(|e| format!("ingest: {e:?}"))?;
        println!(
            "  ingest: {} claims, {} commits, {} lanes, final batch {}, peak in flight {:.1} MiB",
            report.claims,
            report.commits,
            report.lanes,
            report.final_batch_claims,
            report.peak_in_flight_bytes as f64 / (1 << 20) as f64
        );
        vec![Ok((Vec::new(), Vec::new()))]
    } else {
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..opts.sessions.max(1))
                .map(|_| {
                    scope.spawn(|| {
                        let session = db.open_session().map_err(|e| format!("{e:?}"))?;
                        let mut converter = Converter::new(model);
                        let mut asserts = Vec::new();
                        let mut commits = Vec::new();
                        loop {
                            let k = next.fetch_add(1, Ordering::Relaxed);
                            let streamed;
                            let chunk: &[Claim] = if opts.stream {
                                let Some(at) = index_chunks.get(k) else { break };
                                streamed = converter.claims(at);
                                &streamed
                            } else {
                                let Some(chunk) = chunks.get(k) else { break };
                                chunk
                            };
                            let t = Instant::now();
                            for claim in chunk.iter() {
                                db.assert_claim(&session, claim.clone())
                                    .map_err(|e| format!("assert: {e:?}"))?;
                            }
                            asserts.push(t.elapsed());
                            let t = Instant::now();
                            db.commit(&session).map_err(|e| format!("commit: {e:?}"))?;
                            commits.push((t, t.elapsed()));
                        }
                        Ok((asserts, commits))
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        })
    };
    let ingest_wall = wall.elapsed();
    if opts.declare_after {
        declare_after(&db, model)?;
    }
    let mut asserts = Vec::new();
    let mut commits = Vec::new();
    for r in per_thread {
        let (a, c) = r?;
        asserts.extend(a);
        commits.extend(c);
    }
    commits.sort_by_key(|(at, _)| *at);
    let commits: Vec<Duration> = commits.into_iter().map(|(_, d)| d).collect();
    let (commit_early, commit_late) = early_late(&commits);
    let t = Instant::now();
    db.wait_indexes()
        .map_err(|e| format!("wait_indexes: {e:?}"))?;
    let index_catch_up = t.elapsed();
    let runs = db.inner().index_runs();
    if runs.runs > 0 || runs.failed_spills > 0 || runs.key_runs > 0 {
        println!(
            "  index runs: incidence {} files, {} rows; tags and scopes {} files, {} entries; {} failed spills",
            runs.runs, runs.rows, runs.key_runs, runs.key_entries, runs.failed_spills
        );
    }
    let (rss_after, peak_rss) = rss();
    if opts.stream {
        // Reads and verification need the list; build it after measuring.
        claims = Converter::new(model).claims(&indices);
    }
    let payload_bytes: u64 = claims.iter().map(|c| c.payload().len() as u64).sum();
    let endpoints: usize = claims.iter().map(|c| c.endpoints().len()).sum();

    // ---- reads ----
    let mut reads = Vec::new();
    let mut roundtrip_ok = None;
    if !opts.skip_reads {
        read_suite(
            model,
            &indices,
            &claims,
            &db,
            opts,
            &mut reads,
            &mut roundtrip_ok,
        );
    }
    let disk_before_close = dir_bytes(dir.path());
    let live_before_close = db.live_ids(SCOPE_ROOTED, None, ReadView::Live).len()
        + db.live_ids(SCOPE_RESOURCE, None, ReadView::Live).len();
    if live_before_close != claims.len() {
        println!(
            "  LIVE MISMATCH before close: live_ids={live_before_close} expected={}",
            claims.len()
        );
    }

    // ---- close and reopen ----
    let t = Instant::now();
    drop(db);
    let close = t.elapsed();
    let disk_bytes = dir_bytes(dir.path()).max(disk_before_close);
    let t = Instant::now();
    let db = InfiniteDb::open_with(dir.path(), opts.open_options())
        .map_err(|e| format!("reopen: {e:?}"))?;
    let reopen = t.elapsed();
    let live = db.live_ids(SCOPE_ROOTED, None, ReadView::Live).len()
        + db.live_ids(SCOPE_RESOURCE, None, ReadView::Live).len();
    let mut missing = 0usize;
    let mut wrong = 0usize;
    for claim in &claims {
        match db.fetch_latest(claim.id(), ReadView::Live) {
            None => missing += 1,
            Some(c) if c.payload() != claim.payload() => wrong += 1,
            Some(_) => {}
        }
    }
    let reopen_ok = live == claims.len() && missing == 0 && wrong == 0;
    if !reopen_ok {
        println!(
            "  REOPEN MISMATCH: live_ids={live} expected={} missing={missing} wrong_payload={wrong}",
            claims.len()
        );
    }
    drop(db);

    Ok(CutResult {
        label: cut.label(),
        sessions: opts.sessions.max(1),
        claims: claims.len(),
        source_bytes,
        payload_bytes,
        endpoints,
        convert,
        assert: Summary::of(asserts),
        commit: Summary::of(commits),
        commit_early,
        commit_late,
        ingest_wall,
        index_catch_up,
        disk_bytes,
        rss_growth: rss_after.saturating_sub(rss_before),
        peak_rss,
        reads,
        close,
        reopen,
        reopen_ok,
        roundtrip_ok,
    })
}

/// Median of the first and of the last tenth of `times`.
fn early_late(times: &[Duration]) -> (Duration, Duration) {
    if times.is_empty() {
        return (Duration::ZERO, Duration::ZERO);
    }
    let w = (times.len() / 10).max(1);
    let median = |slice: &[Duration]| {
        let mut v = slice.to_vec();
        v.sort_unstable();
        v[v.len() / 2]
    };
    (median(&times[..w]), median(&times[times.len() - w..]))
}

fn timed<T>(f: impl FnOnce() -> T) -> (T, Duration) {
    let t = Instant::now();
    let out = f();
    (out, t.elapsed())
}

fn read_suite(
    model: &Model,
    indices: &[usize],
    claims: &[Claim],
    db: &InfiniteDb,
    opts: &Options,
    reads: &mut Vec<ReadResult>,
    roundtrip_ok: &mut Option<bool>,
) {
    let mut rng = Rng::new(0x1FC);
    let n = opts.samples.max(1);

    // 1. Point read by id.
    let mut lat = Vec::with_capacity(n);
    let mut misses = 0;
    for _ in 0..n {
        let claim = &claims[rng.below(claims.len())];
        let (got, d) = timed(|| db.fetch_latest(claim.id(), ReadView::Live));
        lat.push(d);
        if got.is_none_or(|g| g.payload() != claim.payload()) {
            misses += 1;
        }
    }
    reads.push(ReadResult {
        name: "fetch_latest (point read by id)".into(),
        summary: Summary::of(lat),
        note: format!("misses={misses}"),
    });

    // 2. Reverse references: who points at x?
    let with_refs: Vec<&Claim> = claims
        .iter()
        .filter(|c| c.endpoints().len() > 1 && opts.reverse_index.indexes(c.kind().as_str()))
        .collect();
    if !with_refs.is_empty() {
        let mut lat = Vec::with_capacity(n);
        let mut misses = 0;
        let mut rows = 0;
        for _ in 0..n {
            let source = with_refs[rng.below(with_refs.len())];
            let heads = &source.endpoints()[1..];
            let target = heads[rng.below(heads.len())].node();
            let (got, d) =
                timed(|| db.incident(target, Some(Polarity::Head), None, ReadView::Live));
            lat.push(d);
            let got = got.unwrap_or_default();
            rows += got.len();
            if !got.iter().any(|(id, _)| *id == source.id()) {
                misses += 1;
            }
        }
        reads.push(ReadResult {
            name: "incident Head (who references x)".into(),
            summary: Summary::of(lat),
            note: format!("misses={misses} avg_rows={:.1}", rows as f64 / n as f64),
        });
    }

    // 3. Lookup by the original STEP number (tag index).
    let mut lat = Vec::with_capacity(n.min(2_000));
    let mut misses = 0;
    for _ in 0..n.min(2_000) {
        let claim = &claims[rng.below(claims.len())];
        let step = claim.tags().get(TAG_STEP).unwrap_or(0);
        let (got, d) =
            timed(|| db.find_by_tag(claim.scope(), None, TAG_STEP, step, ReadView::Live));
        lat.push(d);
        if got.as_slice() != [claim.id()] {
            misses += 1;
        }
    }
    reads.push(ReadResult {
        name: "find_by_tag #n (lookup by STEP number)".into(),
        summary: Summary::of(lat),
        note: format!("misses={misses}"),
    });

    // 4. All ids of a kind: the three most common kinds and the rarest.
    let mut kinds: HashMap<&str, (usize, &Claim)> = HashMap::new();
    for claim in claims {
        kinds.entry(claim.kind().as_str()).or_insert((0, claim)).0 += 1;
    }
    let mut ranked: Vec<(&str, usize, &Claim)> =
        kinds.into_iter().map(|(k, (c, s))| (k, c, s)).collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    let mut picks: Vec<_> = ranked.iter().take(3).collect();
    if ranked.len() > 3 {
        picks.push(ranked.last().unwrap());
    }
    for (kind, expected, sample) in picks {
        let k = Kind::new(*kind);
        let mut lat = Vec::new();
        let mut rows = 0;
        for _ in 0..5 {
            let (got, d) = timed(|| db.live_ids(sample.scope(), Some(&k), ReadView::Live));
            rows = got.len();
            lat.push(d);
        }
        reads.push(ReadResult {
            name: format!("live_ids kind={kind}"),
            summary: Summary::of(lat),
            note: format!("rows={rows} expected={expected}"),
        });
    }

    // 5. One floor: elements by storey tag, then walk their references.
    let mut storeys: HashMap<u64, usize> = HashMap::new();
    for claim in claims {
        if let Some(s) = claim.tags().get(TAG_STOREY) {
            *storeys.entry(s).or_default() += 1;
        }
    }
    if let Some((&storey, _)) = storeys.iter().max_by_key(|(s, c)| (**c, **s)) {
        let (seeds, d) =
            timed(|| db.find_by_tag(SCOPE_ROOTED, None, TAG_STOREY, storey, ReadView::Live));
        let name = model
            .storeys
            .get(storey as usize - 1)
            .map_or(String::new(), |s| s.name.clone());
        reads.push(ReadResult {
            name: format!("find_by_tag storey={storey} ({name})"),
            summary: Summary::of(vec![d]),
            note: format!("rows={}", seeds.len()),
        });
        let (reached, d) = timed(|| walk(db, &seeds));
        reads.push(ReadResult {
            name: "walk floor (BFS over refs via fetch_latest)".into(),
            summary: Summary::of(vec![d]),
            note: format!("claims={reached} ({})", fmt_rate(per_sec(reached, d))),
        });
    }

    // 6. Full scan of both scopes, and rebuild the STEP text from it.
    let ((rooted, resource), d) = timed(|| {
        (
            db.inner().query(SCOPE_ROOTED),
            db.inner().query(SCOPE_RESOURCE),
        )
    });
    let scanned = rooted.len() + resource.len();
    reads.push(ReadResult {
        name: "query full scan (both scopes)".into(),
        summary: Summary::of(vec![d]),
        note: format!("claims={scanned} ({})", fmt_rate(per_sec(scanned, d))),
    });
    let (ok, d) = timed(|| {
        let mut from_db: Vec<(u64, &Claim)> = rooted
            .iter()
            .chain(resource.iter())
            .map(|c| (c.tags().get(TAG_STEP).unwrap_or(0), c))
            .collect();
        from_db.sort_by_key(|(s, _)| *s);
        let mut a = blake3::Hasher::new();
        for (step, claim) in &from_db {
            a.update(step_line(*step, claim).as_bytes());
        }
        let mut sorted: Vec<usize> = indices.to_vec();
        sorted.sort_by_key(|&i| model.entities()[i].step);
        let mut b = blake3::Hasher::new();
        for i in sorted {
            b.update(model.entities()[i].to_line().as_bytes());
        }
        a.finalize() == b.finalize()
    });
    *roundtrip_ok = Some(ok);
    reads.push(ReadResult {
        name: "rebuild STEP text from scan + compare".into(),
        summary: Summary::of(vec![d]),
        note: format!("identical={ok}"),
    });
    drop((rooted, resource));

    // 7. Seal a repeatable cut and read presence through it.
    let (cut, d) = timed(|| db.seal(Duration::from_secs(60)));
    reads.push(ReadResult {
        name: "seal (repeatable cut)".into(),
        summary: Summary::of(vec![d]),
        note: if cut.is_ok() {
            "ok".into()
        } else {
            format!("{cut:?}")
        },
    });
    if let Ok(cut) = cut {
        let mut lat = Vec::with_capacity(n);
        let mut absent = 0;
        for _ in 0..n {
            let claim = &claims[rng.below(claims.len())];
            let (p, d) = timed(|| db.presence(claim.id(), &cut));
            lat.push(d);
            if !matches!(p, Ok(infinite_db::Presence::Present(_))) {
                absent += 1;
            }
        }
        reads.push(ReadResult {
            name: "presence at sealed cut".into(),
            summary: Summary::of(lat),
            note: format!("not_present={absent}"),
        });
        let mut lat = Vec::with_capacity(n);
        for _ in 0..n {
            let claim = &claims[rng.below(claims.len())];
            let (_, d) = timed(|| db.fetch_latest(claim.id(), ReadView::Sealed(&cut)));
            lat.push(d);
        }
        reads.push(ReadResult {
            name: "fetch_latest at sealed cut".into(),
            summary: Summary::of(lat),
            note: String::new(),
        });
    }

    // 8. Parallel point reads.
    if opts.read_threads > 1 {
        let ids: Vec<NodeId> = (0..n)
            .map(|_| claims[rng.below(claims.len())].id())
            .collect();
        let t = Instant::now();
        std::thread::scope(|scope| {
            for k in 0..opts.read_threads {
                let ids = &ids;
                scope.spawn(move || {
                    for j in 0..ids.len() {
                        let id = ids[(j * 7 + k * 131) % ids.len()];
                        std::hint::black_box(db.fetch_latest(id, ReadView::Live));
                    }
                });
            }
        });
        let d = t.elapsed();
        let total = n * opts.read_threads;
        reads.push(ReadResult {
            name: format!("fetch_latest x{} threads", opts.read_threads),
            summary: Summary::of(vec![d]),
            note: format!("ops={total} ({})", fmt_rate(per_sec(total, d))),
        });
    }
}

/// Breadth-first walk from `seeds` over Head endpoints.
fn walk(db: &InfiniteDb, seeds: &[NodeId]) -> usize {
    let mut seen: HashSet<NodeId> = seeds.iter().copied().collect();
    let mut queue: VecDeque<NodeId> = seeds.iter().copied().collect();
    let mut reached = 0;
    while let Some(id) = queue.pop_front() {
        let Some(claim) = db.fetch_latest(id, ReadView::Live) else {
            continue;
        };
        reached += 1;
        for ep in claim.endpoints() {
            if ep.polarity() == Polarity::Head && seen.insert(ep.node()) {
                queue.push_back(ep.node());
            }
        }
    }
    reached
}

pub fn step_line(step: u64, claim: &Claim) -> String {
    let args = String::from_utf8_lossy(claim.payload());
    if claim.kind().as_str() == "COMPLEX" {
        format!("#{step}= {args};")
    } else {
        format!("#{step}= {}{args};", claim.kind().as_str())
    }
}

pub fn print(r: &CutResult) {
    println!();
    println!(
        "=== cut {}  sessions={}  claims={}  source={}  endpoints={}",
        r.label,
        r.sessions,
        r.claims,
        fmt_bytes(r.source_bytes),
        r.endpoints
    );
    println!("  convert (IFC -> claims)   {}", fmt_d(r.convert));
    println!(
        "  ingest wall               {}   {} claims   {}/s source",
        fmt_d(r.ingest_wall),
        fmt_rate(per_sec(r.claims, r.ingest_wall)),
        fmt_bytes((r.source_bytes as f64 / r.ingest_wall.as_secs_f64().max(1e-9)) as u64)
    );
    println!(
        "  per batch: assert p50 {}  commit p50 {}  p99 {}  max {}  ({} commits)",
        fmt_d(r.assert.p50),
        fmt_d(r.commit.p50),
        fmt_d(r.commit.p99),
        fmt_d(r.commit.max),
        r.commit.count
    );
    println!(
        "  commit first 10% p50 {}  last 10% p50 {}  (growth x{:.2})",
        fmt_d(r.commit_early),
        fmt_d(r.commit_late),
        r.commit_late.as_secs_f64() / r.commit_early.as_secs_f64().max(1e-9)
    );
    println!("  index catch-up            {}", fmt_d(r.index_catch_up));
    println!(
        "  disk {}  ({:.0} B/claim)   rss growth {}  ({:.0} B/claim)   peak rss {}",
        fmt_bytes(r.disk_bytes),
        r.disk_bytes as f64 / r.claims as f64,
        fmt_bytes(r.rss_growth),
        r.rss_growth as f64 / r.claims as f64,
        fmt_bytes(r.peak_rss)
    );
    if !r.reads.is_empty() {
        println!("  reads:");
        for read in &r.reads {
            let s = &read.summary;
            if s.count > 1 {
                println!(
                    "    {:<44} p50 {:>9}  p99 {:>9}  {:>10}   {}",
                    read.name,
                    fmt_d(s.p50),
                    fmt_d(s.p99),
                    fmt_rate(s.ops_per_sec()),
                    read.note
                );
            } else {
                println!(
                    "    {:<44} {:>9}   {}",
                    read.name,
                    fmt_d(s.total),
                    read.note
                );
            }
        }
    }
    println!(
        "  close {}   reopen {}   reopen verified={}",
        fmt_d(r.close),
        fmt_d(r.reopen),
        r.reopen_ok
    );
}

pub fn json(r: &CutResult) -> Json {
    Json::obj([
        ("cut", Json::from(r.label.clone())),
        ("sessions", Json::from(r.sessions)),
        ("claims", Json::from(r.claims)),
        ("source_bytes", Json::from(r.source_bytes)),
        ("payload_bytes", Json::from(r.payload_bytes)),
        ("endpoints", Json::from(r.endpoints)),
        ("convert_ms", ms(r.convert)),
        ("ingest_wall_ms", ms(r.ingest_wall)),
        (
            "claims_per_sec",
            Json::Num(per_sec(r.claims, r.ingest_wall)),
        ),
        ("assert_per_batch", r.assert.json()),
        ("commit_per_batch", r.commit.json()),
        ("commit_first_tenth_p50_ms", ms(r.commit_early)),
        ("commit_last_tenth_p50_ms", ms(r.commit_late)),
        ("index_catch_up_ms", ms(r.index_catch_up)),
        ("disk_bytes", Json::from(r.disk_bytes)),
        ("rss_growth_bytes", Json::from(r.rss_growth)),
        ("peak_rss_bytes", Json::from(r.peak_rss)),
        (
            "reads",
            Json::Arr(
                r.reads
                    .iter()
                    .map(|read| {
                        Json::obj([
                            ("name", Json::from(read.name.clone())),
                            ("timing", read.summary.json()),
                            ("note", Json::from(read.note.clone())),
                        ])
                    })
                    .collect(),
            ),
        ),
        ("close_ms", ms(r.close)),
        ("reopen_ms", ms(r.reopen)),
        ("reopen_ok", Json::from(r.reopen_ok)),
        (
            "roundtrip_ok",
            r.roundtrip_ok.map_or(Json::Null, Json::from),
        ),
    ])
}

/// Write `model`'s `cut` into a database at `path` that is kept.
pub fn convert_into(
    model: &Model,
    cut: &Cut,
    path: &Path,
    opts: &Options,
) -> Result<(usize, Duration), String> {
    let indices = model.select(cut)?;
    let claims = Converter::new(model).claims(&indices);
    let db = InfiniteDb::open_with(path, opts.open_options()).map_err(|e| format!("{e:?}"))?;
    let session = db.open_session().map_err(|e| format!("{e:?}"))?;
    let t = Instant::now();
    for chunk in claims.chunks(opts.batch.max(1)) {
        for claim in chunk {
            db.assert_claim(&session, claim.clone())
                .map_err(|e| format!("{e:?}"))?;
        }
        db.commit(&session).map_err(|e| format!("{e:?}"))?;
    }
    let took = t.elapsed();
    drop(db);
    Ok((claims.len(), took))
}

/// The recipe `--declare` commits: storey is the tag the reads use (step
/// numbers are only for round-trip checks, which a scan answers the same),
/// reverse rows for rooted types, and both scopes. `IFCB_NO_SCOPES` leaves
/// the scopes out, to measure what their id sets cost.
fn recipe(model: &Model) -> infinite_db::index_recipe::IndexRecipe {
    let rooted: std::collections::BTreeSet<String> = model
        .entities()
        .iter()
        .filter(|e| e.guid.is_some())
        .map(|e| e.kind.clone())
        .collect();
    let scopes = match std::env::var_os("IFCB_NO_SCOPES") {
        Some(_) => Vec::new(),
        None => vec![SCOPE_ROOTED, SCOPE_RESOURCE],
    };
    infinite_db::index_recipe::IndexRecipe::new()
        .with_tags([crate::model::TAG_STOREY])
        .with_reverse_kinds(rooted)
        .with_scopes(scopes)
}

fn declare(db: &InfiniteDb, model: &Model) -> Result<(), String> {
    let session = db.open_session().map_err(|e| format!("{e:?}"))?;
    db.assert_claim(
        &session,
        recipe(model).claim(
            infinite_db::NodeId::from_raw(u128::MAX),
            infinite_db::SpaceId(9),
        ),
    )
    .map_err(|e| format!("declare: {e:?}"))?;
    db.commit(&session).map_err(|e| format!("declare: {e:?}"))?;
    Ok(())
}

/// `--declare-after`: change the plan on a full database and time what a
/// writer sees while it builds in the background (D-050-57).
fn declare_after(db: &InfiniteDb, model: &Model) -> Result<(), String> {
    let t = Instant::now();
    declare(db, model)?;
    let returned = t.elapsed();
    let session = db.open_session().map_err(|e| format!("{e:?}"))?;
    let mut waits = Vec::new();
    let mut n = 0u128;
    while db.inner().index_status().built < db.inner().index_status().declared {
        n += 1;
        let probe = Claim::new(
            infinite_db::NodeId::from_raw(u128::MAX - n),
            infinite_db::RevisionId::ZERO,
            infinite_db::SpaceId(9),
            infinite_db::Kind::new("probe"),
        );
        let c = Instant::now();
        db.assert_claim(&session, probe)
            .map_err(|e| format!("{e:?}"))?;
        db.commit(&session).map_err(|e| format!("{e:?}"))?;
        waits.push(c.elapsed());
    }
    db.inner()
        .wait_index_plan(Duration::from_secs(600))
        .map_err(|e| format!("{e:?}"))?;
    let built = t.elapsed();
    waits.sort_unstable();
    let p50 = waits.get(waits.len() / 2).copied().unwrap_or_default();
    let max = waits.last().copied().unwrap_or_default();
    println!(
        "  declare after load: commit returned {returned:.2?}, built {built:.2?}; {} commits meanwhile, p50 {p50:.2?}, max {max:.2?}",
        waits.len()
    );
    Ok(())
}
