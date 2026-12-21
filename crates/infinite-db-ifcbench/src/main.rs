//! `ifcbench`: convert an IFC file into infinite-db claims and time writes
//! and reads over cuts of it. See the crate README for the mapping.

mod bench;
mod model;
mod sizes;
mod stats;
mod step;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use infinite_db::InfiniteDb;

use crate::bench::Options;
use crate::model::{Cut, IdMode, Model, SCOPE_RESOURCE, SCOPE_ROOTED, TAG_STEP};
use crate::stats::{Json, fmt_bytes, fmt_d, fmt_rate, per_sec};

const DEFAULT_CUTS: &str = "pct:1,pct:10,pct:25,pct:50,all,rooted,resources,props,storey:largest";

const USAGE: &str = "\
ifcbench: benchmark infinite-db with an IFC (STEP) file

USAGE:
  ifcbench inspect <file.ifc>
  ifcbench bench   <file.ifc> [options]
  ifcbench convert <file.ifc> <db-dir> [--cut CUT] [--batch N] [--shards N] [--ids MODE]
  ifcbench export  <db-dir> <out.ifc> [--shards N]
  ifcbench sizes   <file.ifc> [--ids MODE]
                  where each claim's bytes go, and what dictionary packing
                  or page compression would save (CF6)
  ifcbench open    <db-dir> [<file.ifc>] [--shards N] [--samples N] [--block-cache SIZE]
                  open a converted database, report open time and RSS, and
                  (given the IFC file it came from) time cold and warm fetches

CUTS (comma-separated for --cuts):
  all             every instance
  pct:<p>         the first p% of instances in file order (pct:10)
  rooted          IfcRoot objects only (have a GlobalId)
  resources       everything without a GlobalId (geometry, placements...)
  props           property sets, properties, quantities and their rels
  kind:<TYPE>     one IFC type, e.g. kind:IFCCARTESIANPOINT
  storey:<s>      one floor and everything it reaches; s = largest | 3 | name

BENCH OPTIONS:
  --cuts LIST         default: pct:1,pct:10,pct:25,pct:50,all,rooted,resources,props,storey:largest
  --sessions LIST     writer sessions (threads), each cut runs once per value; default 1
  --batch N           claims per commit; default 1000
  --shards N          shard count; default 8
  --checkpoint N      commits between checkpoints; default 64
  --samples N         point reads per read test; default 20000
  --read-threads N    threads for the parallel read test; default 4
  --workdir DIR       where the temporary databases go (default: system temp)
  --no-reads          time writes, close and reopen only
  --io-threads N       shard I/O threads; default 0 = the engine's default
  --stream            convert each batch just before writing it, so the
                      claim list is never held whole while the db fills
  --ingest            load through Database::ingest (one lane per session,
                      self-sized batches, byte backpressure); implies --stream
  --ingest-target MS  commit time --ingest sizes batches for (default 250)
  --declare           commit an index recipe first: a tag index for storey
                      only, reverse rows for rooted types only (D-050-56)
  --declare-after     commit the same recipe after loading, and time the
                      background rebuild and commits during it (D-050-57)
  --memory-budget SIZE  OpenOptions::memory_budget (e.g. 512m)
  --index-memory SIZE  incidence rows kept in memory before the older ones
                      go to sorted run files (D-050-58); default: an eighth
                      of --memory-budget, or all in memory
  --ids MODE          ids for instances without a GlobalId: hashed (default)
                      or sequential (file-hash prefix + #n, keeps locality)
  --reverse-index R   all (default) or rooted: node -> claim rows only for
                      types with a GlobalId, not geometry
  --block-cache SIZE  keep at most SIZE of decoded sealed blocks in memory
                      (bytes, or with k/m/g, e.g. 256m); default: all
  --index-partitions N  incidence partitions (index threads); default 0 =
                      one per CPU
  --durability-window MS  commits are visible at once and durable within
                      MS milliseconds (D-050-52); default: durable on return
  --plain-blocks      write uncompressed blocks (default: LZ4 pages, D-050-63)
  --json PATH         also write the results as JSON
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("inspect") => inspect(&args[1..]),
        Some("bench") => run_bench(&args[1..]),
        Some("convert") => convert(&args[1..]),
        Some("export") => export(&args[1..]),
        Some("open") => open_db(&args[1..]),
        Some("sizes") => sizes(&args[1..]),
        _ => {
            print!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

struct Flags {
    positional: Vec<String>,
    named: Vec<(String, Option<String>)>,
}

impl Flags {
    fn parse(args: &[String]) -> Self {
        let mut positional = Vec::new();
        let mut named = Vec::new();
        let mut i = 0;
        while i < args.len() {
            let a = &args[i];
            if let Some(name) = a.strip_prefix("--") {
                if let Some((k, v)) = name.split_once('=') {
                    named.push((k.to_string(), Some(v.to_string())));
                } else if matches!(
                    name,
                    "no-reads" | "stream" | "ingest" | "declare" | "declare-after"
                ) {
                    named.push((name.to_string(), None));
                } else {
                    named.push((name.to_string(), args.get(i + 1).cloned()));
                    i += 1;
                }
            } else {
                positional.push(a.clone());
            }
            i += 1;
        }
        Self { positional, named }
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.named
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .and_then(|(_, v)| v.as_deref())
    }

    fn has(&self, name: &str) -> bool {
        self.named.iter().any(|(k, _)| k == name)
    }

    fn num<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T, String> {
        match self.get(name) {
            Some(v) => v
                .parse()
                .map_err(|_| format!("bad value for --{name}: {v}")),
            None => Ok(default),
        }
    }

    fn ids(&self) -> Result<IdMode, String> {
        IdMode::parse(self.get("ids").unwrap_or("hashed"))
    }

    fn options(&self) -> Result<Options, String> {
        Ok(Options {
            sessions: 1,
            batch: self.num("batch", 1_000)?,
            shards: self.num("shards", 8)?,
            checkpoint_commits: self.num("checkpoint", 64)?,
            samples: self.num("samples", 20_000)?,
            read_threads: self.num("read-threads", 4)?,
            workdir: self.get("workdir").map(PathBuf::from),
            skip_reads: self.has("no-reads"),
            stream: self.has("stream") || self.has("ingest"),
            ingest: self.has("ingest"),
            declare: self.has("declare"),
            declare_after: self.has("declare-after"),
            ingest_target_ms: self.num("ingest-target", 250)?,
            memory_budget: match self.get("memory-budget") {
                Some(v) => Some(parse_bytes(v)?),
                None => None,
            },
            index_memory: match self.get("index-memory") {
                Some(v) => Some(parse_bytes(v)?),
                None => None,
            },
            io_threads: self.num("io-threads", 0)?,
            reverse_index: infinite_db::ReverseIndex::All,
            block_cache: match self.get("block-cache") {
                Some(v) => Some(parse_bytes(v)?),
                None => None,
            },
            index_partitions: self.num("index-partitions", 0)?,
            durability_window_ms: match self.get("durability-window") {
                Some(_) => Some(self.num("durability-window", 5)?),
                None => None,
            },
            plain_blocks: self.has("plain-blocks"),
        })
    }

    /// `--reverse-index all` (default) or `rooted`: reverse rows only for
    /// the IFC types that have a GlobalId (objects and relationships), not
    /// for geometry and other resources.
    fn reverse_index(&self, model: &Model) -> Result<infinite_db::ReverseIndex, String> {
        match self.get("reverse-index").unwrap_or("all") {
            "all" => Ok(infinite_db::ReverseIndex::All),
            "rooted" => Ok(infinite_db::ReverseIndex::only(
                model
                    .entities()
                    .iter()
                    .filter(|e| e.guid.is_some())
                    .map(|e| e.kind.clone())
                    .collect::<std::collections::BTreeSet<_>>(),
            )),
            other => Err(format!("unknown --reverse-index {other:?} (all | rooted)")),
        }
    }
}

fn load(path: &str, ids: IdMode) -> Result<Model, String> {
    let t = Instant::now();
    let bytes = std::fs::read(path).map_err(|e| format!("{path}: {e}"))?;
    let read = t.elapsed();
    let t = Instant::now();
    let file = step::parse(&bytes);
    let parse = t.elapsed();
    let hash = *blake3::hash(&bytes).as_bytes();
    let t = Instant::now();
    let model = Model::with_ids(file, hash, ids);
    let index = t.elapsed();
    println!(
        "loaded {path}: {} ({}), schema {}, {} instances; read {}, parse {} ({}), model {}",
        fmt_bytes(bytes.len() as u64),
        bytes.len(),
        if model.file.schema.is_empty() {
            "?"
        } else {
            &model.file.schema
        },
        model.entities().len(),
        fmt_d(read),
        fmt_d(parse),
        fmt_rate(per_sec(model.entities().len(), parse)),
        fmt_d(index),
    );
    if model.duplicate_guids > 0 {
        println!(
            "note: {} instances reuse a GlobalId already taken; they get hashed ids",
            model.duplicate_guids
        );
    }
    Ok(model)
}

fn sizes(args: &[String]) -> Result<(), String> {
    let flags = Flags::parse(args);
    let path = flags.positional.first().ok_or("sizes needs <file.ifc>")?;
    let model = load(path, flags.ids()?)?;
    sizes::report(&model);
    Ok(())
}

fn inspect(args: &[String]) -> Result<(), String> {
    let flags = Flags::parse(args);
    let path = flags.positional.first().ok_or("inspect needs a file")?;
    let model = load(path, flags.ids()?)?;
    let entities = model.entities();
    let rooted = entities.iter().filter(|e| e.guid.is_some()).count();
    let refs: usize = entities.iter().map(|e| e.refs.len()).sum();
    let payload: usize = entities.iter().map(|e| e.args.len()).sum();
    println!(
        "rooted {rooted}, resources {}, references {refs}, argument bytes {}",
        entities.len() - rooted,
        fmt_bytes(payload as u64)
    );
    let mut kinds: std::collections::HashMap<&str, usize> = Default::default();
    for e in entities {
        *kinds.entry(e.kind.as_str()).or_default() += 1;
    }
    let mut kinds: Vec<_> = kinds.into_iter().collect();
    kinds.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    println!("{} distinct types; top 15:", kinds.len());
    for (k, n) in kinds.iter().take(15) {
        println!("  {n:>9}  {k}");
    }
    println!("storeys:");
    for s in &model.storeys {
        println!(
            "  {:>2}  #{:<8} {:<24} {} elements",
            s.ordinal, s.step, s.name, s.elements
        );
    }
    println!("cut sizes:");
    for label in DEFAULT_CUTS.split(',') {
        let cut = Cut::parse(label)?;
        match model.select(&cut) {
            Ok(sel) => println!("  {:<16} {:>9} claims", label, sel.len()),
            Err(e) => println!("  {label:<16} {e}"),
        }
    }
    Ok(())
}

fn run_bench(args: &[String]) -> Result<(), String> {
    let flags = Flags::parse(args);
    let path = flags.positional.first().ok_or("bench needs a file")?;
    let base = flags.options()?;
    let cuts: Vec<Cut> = flags
        .get("cuts")
        .unwrap_or(DEFAULT_CUTS)
        .split(',')
        .map(Cut::parse)
        .collect::<Result<_, _>>()?;
    let sessions: Vec<usize> = flags
        .get("sessions")
        .unwrap_or("1")
        .split(',')
        .map(|s| s.parse().map_err(|_| format!("bad --sessions value {s}")))
        .collect::<Result<_, _>>()?;
    let model = load(path, flags.ids()?)?;
    let base = Options {
        reverse_index: flags.reverse_index(&model)?,
        ..base
    };
    println!(
        "ids={:?} reverse_index={}",
        model.id_mode,
        match &base.reverse_index {
            infinite_db::ReverseIndex::All => "all".to_string(),
            infinite_db::ReverseIndex::Only(k) => format!("only {} kinds", k.len()),
            infinite_db::ReverseIndex::Except(k) => format!("except {} kinds", k.len()),
        }
    );
    println!(
        "options: batch={} shards={} index_partitions={} checkpoint={} samples={} read_threads={} cpus={}",
        base.batch,
        base.shards,
        base.index_partitions,
        base.checkpoint_commits,
        base.samples,
        base.read_threads,
        std::thread::available_parallelism().map_or(1, |n| n.get())
    );
    let mut results = Vec::new();
    for cut in &cuts {
        for &s in &sessions {
            let opts = Options {
                sessions: s,
                ..base.clone()
            };
            match bench::run_cut(&model, cut, &opts) {
                Ok(r) => {
                    bench::print(&r);
                    results.push(r);
                }
                Err(e) => println!("\n=== cut {}: skipped ({e})", cut.label()),
            }
        }
    }
    println!();
    println!(
        "{:<16} {:>4} {:>9} {:>10} {:>11} {:>10} {:>10} {:>10} {:>10}",
        "cut", "ses", "claims", "ingest", "claims/s", "commit p50", "fetch p50", "disk", "reopen"
    );
    for r in &results {
        let fetch = r
            .reads
            .first()
            .map_or("-".to_string(), |x| fmt_d(x.summary.p50));
        println!(
            "{:<16} {:>4} {:>9} {:>10} {:>11} {:>10} {:>10} {:>10} {:>10}",
            r.label,
            r.sessions,
            r.claims,
            fmt_d(r.ingest_wall),
            fmt_rate(per_sec(r.claims, r.ingest_wall)),
            fmt_d(r.commit.p50),
            fetch,
            fmt_bytes(r.disk_bytes),
            fmt_d(r.reopen)
        );
    }
    let failed: Vec<&str> = results
        .iter()
        .filter(|r| !r.reopen_ok || r.roundtrip_ok == Some(false))
        .map(|r| r.label.as_str())
        .collect();
    if let Some(out) = flags.get("json") {
        let doc = Json::obj([
            ("file", Json::from(path.as_str())),
            ("instances", Json::from(model.entities().len())),
            ("schema", Json::from(model.file.schema.clone())),
            ("batch", Json::from(base.batch)),
            ("shards", Json::from(base.shards)),
            ("checkpoint_commits", Json::from(base.checkpoint_commits)),
            (
                "cpus",
                Json::from(std::thread::available_parallelism().map_or(1, |n| n.get())),
            ),
            (
                "results",
                Json::Arr(results.iter().map(bench::json).collect()),
            ),
        ]);
        std::fs::write(out, doc.render()).map_err(|e| format!("{out}: {e}"))?;
        println!("wrote {out}");
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(format!("verification failed for: {}", failed.join(", ")))
    }
}

fn convert(args: &[String]) -> Result<(), String> {
    let flags = Flags::parse(args);
    let [path, out] = flags.positional.as_slice() else {
        return Err("convert needs <file.ifc> <db-dir>".into());
    };
    let cut = Cut::parse(flags.get("cut").unwrap_or("all"))?;
    let opts = flags.options()?;
    let model = load(path, flags.ids()?)?;
    let opts = Options {
        reverse_index: flags.reverse_index(&model)?,
        ..opts
    };
    std::fs::create_dir_all(out).map_err(|e| format!("{out}: {e}"))?;
    let (n, took) = bench::convert_into(&model, &cut, out.as_ref(), &opts)?;
    println!(
        "wrote {n} claims to {out} in {} ({}); {} on disk",
        fmt_d(took),
        fmt_rate(per_sec(n, took)),
        fmt_bytes(stats::dir_bytes(out.as_ref()))
    );
    Ok(())
}

fn export(args: &[String]) -> Result<(), String> {
    let flags = Flags::parse(args);
    let [db_dir, out] = flags.positional.as_slice() else {
        return Err("export needs <db-dir> <out.ifc>".into());
    };
    let opts = flags.options()?;
    let t = Instant::now();
    let db = InfiniteDb::open_with(db_dir, opts.open_options()).map_err(|e| format!("{e:?}"))?;
    let opened = t.elapsed();
    let t = Instant::now();
    let mut claims = db.inner().query(SCOPE_ROOTED);
    claims.extend(db.inner().query(SCOPE_RESOURCE));
    let mut rows: Vec<(u64, String)> = claims
        .iter()
        .map(|c| {
            let step = c.tags().get(TAG_STEP).unwrap_or(0);
            (step, bench::step_line(step, c))
        })
        .collect();
    rows.sort_by_key(|(s, _)| *s);
    let mut text = String::from(
        "ISO-10303-21;\nHEADER;\nFILE_DESCRIPTION(('exported from infinite-db by ifcbench'),'2;1');\nFILE_NAME('','',(''),(''),'','','');\nFILE_SCHEMA(('IFC2X3'));\nENDSEC;\nDATA;\n",
    );
    for (_, line) in &rows {
        text.push_str(line);
        text.push('\n');
    }
    text.push_str("ENDSEC;\nEND-ISO-10303-21;\n");
    std::fs::write(out, &text).map_err(|e| format!("{out}: {e}"))?;
    println!(
        "opened in {}, exported {} instances to {out} in {}",
        fmt_d(opened),
        rows.len(),
        fmt_d(t.elapsed())
    );
    Ok(())
}

fn open_db(args: &[String]) -> Result<(), String> {
    let flags = Flags::parse(args);
    let db_dir = flags.positional.first().ok_or("open needs <db-dir>")?;
    let opts = flags.options()?;
    let open = opts.open_options();
    let (rss_before, _) = stats::rss();
    stats::reset_peak_rss();
    let t = Instant::now();
    let db = InfiniteDb::open_with(db_dir, open).map_err(|e| format!("{e:?}"))?;
    let opened = t.elapsed();
    db.wait_indexes().map_err(|e| format!("{e:?}"))?;
    let indexed = t.elapsed();
    let (rss_after, peak) = stats::rss();
    println!(
        "opened {db_dir} in {} (indexes ready at {}); rss {} (growth {}), peak {}",
        fmt_d(opened),
        fmt_d(indexed),
        fmt_bytes(rss_after),
        fmt_bytes(rss_after.saturating_sub(rss_before)),
        fmt_bytes(peak)
    );
    // Open decodes every block once to derive the indexes; glibc keeps
    // those pages. Hand them back so the rss below is what stays live.
    if let Some(live) = heap_in_use() {
        release_free_memory();
        println!(
            "heap in use {} (what open keeps live); rss after malloc_trim {}",
            fmt_bytes(live),
            fmt_bytes(stats::rss().0)
        );
    }
    let cache = db.inner().block_cache_stats();
    println!(
        "block cache: {} of {} resident, {} hits, {} misses, {} evictions",
        fmt_bytes(cache.resident_bytes),
        cache
            .budget_bytes
            .map_or("unbounded".to_string(), fmt_bytes),
        cache.hits,
        cache.misses,
        cache.evictions
    );
    let Some(path) = flags.positional.get(1) else {
        return Ok(());
    };
    let model = load(path, flags.ids()?)?;
    let n = model.entities().len();
    let samples: usize = flags.num("samples", 20_000)?;
    let mut rng = stats::Rng::new(7);
    let ids: Vec<_> = (0..samples)
        .map(|_| model.id_of_step(model.entities()[rng.below(n)].step))
        .collect();
    for pass in ["cold", "warm"] {
        let mut times = Vec::with_capacity(ids.len());
        let mut found = 0usize;
        for id in &ids {
            let t = Instant::now();
            let got = db.fetch(*id, infinite_db::ReadView::Live);
            times.push(t.elapsed());
            found += usize::from(!got.is_empty());
        }
        let s = stats::Summary::of(times);
        let cache = db.inner().block_cache_stats();
        let (rss_now, _) = stats::rss();
        println!(
            "  fetch {pass}: p50 {} p99 {} ({found}/{} found); cache {} resident, {} misses; rss {}",
            fmt_d(s.p50),
            fmt_d(s.p99),
            ids.len(),
            fmt_bytes(cache.resident_bytes),
            cache.misses,
            fmt_bytes(rss_now)
        );
    }
    Ok(())
}

/// `123`, `64k`, `256m`, `2g` (powers of 1024).
fn parse_bytes(text: &str) -> Result<u64, String> {
    let lower = text.trim().to_ascii_lowercase();
    let (digits, scale) = match lower.chars().last() {
        Some('k') => (&lower[..lower.len() - 1], 1u64 << 10),
        Some('m') => (&lower[..lower.len() - 1], 1u64 << 20),
        Some('g') => (&lower[..lower.len() - 1], 1u64 << 30),
        _ => (lower.as_str(), 1),
    };
    digits
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .ok_or_else(|| format!("bad size: {text}"))
}

/// Bytes glibc malloc has handed out and not had back (all arenas).
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn heap_in_use() -> Option<u64> {
    #[repr(C)]
    struct MallInfo2 {
        arena: usize,
        ordblks: usize,
        smblks: usize,
        hblks: usize,
        hblkhd: usize,
        usmblks: usize,
        fsmblks: usize,
        uordblks: usize,
        fordblks: usize,
        keepcost: usize,
    }
    unsafe extern "C" {
        fn mallinfo2() -> MallInfo2;
    }
    // SAFETY: mallinfo2 only reads allocator statistics.
    let info = unsafe { mallinfo2() };
    Some((info.uordblks + info.hblkhd) as u64)
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn heap_in_use() -> Option<u64> {
    None
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn release_free_memory() -> bool {
    unsafe extern "C" {
        fn malloc_trim(pad: usize) -> i32;
    }
    // SAFETY: glibc's malloc_trim only returns free heap pages to the OS.
    unsafe { malloc_trim(0) };
    true
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn release_free_memory() -> bool {
    false
}
