//! Claims, clocks, random numbers and the doubling ladder.

use std::hint::black_box;
use std::time::{Duration, Instant};

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, KIND_PLACE, Polarity, Role};
use infinite_db::{Claim, InfiniteDb, Kind, NodeId, RevisionId, SealedCut, SpaceId, WriteSession};
use infinite_db_vkey::{Lane, VectorKey};

pub const S: SpaceId = SpaceId(1);
/// Where edge ids start, far from node ids.
pub const BIG: u128 = 1_000_000_000;

pub fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

pub fn claim(raw: u128, kind: &str) -> Claim {
    Claim::new(id(raw), RevisionId::ZERO, S, Kind::new(kind))
}

pub fn node(raw: u128) -> Claim {
    claim(raw, "item").with_payload(vec![7; 64])
}

/// Directed: `a` is the tail, `b` the head.
pub fn edge(kind: &str, raw: u128, a: u128, b: u128) -> Claim {
    claim(raw, kind)
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("a"), id(a)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("b"), id(b)).with_polarity(Polarity::Head),
        ])
}

pub fn group(raw: u128, members: impl IntoIterator<Item = u128>) -> Claim {
    claim(raw, "link").with_endpoints(
        members
            .into_iter()
            .map(|n| Endpoint::new(Role::new("n"), id(n)))
            .collect(),
    )
}

/// Undirected. `Profile::hypergraph()` skips directed claims, so reader
/// shapes must use this one or they measure an empty graph.
pub fn link(raw: u128, a: u128, b: u128) -> Claim {
    group(raw, [a, b])
}

/// A lane of the top `bits` bits of `value`.
pub fn lane(value: u64, bits: u32) -> Lane {
    let bools: Vec<bool> = (0..bits)
        .map(|i| value >> (bits - 1 - i) & 1 == 1)
        .collect();
    Lane::from_bools(&bools, true)
}

/// A place claim: `child` stands in `container` at `(x, y)`, 16 bits each.
pub fn place_at(raw: u128, container: u128, child: u128, x: u64, y: u64) -> Claim {
    let key = VectorKey::new(vec![lane(x, 16), lane(y, 16)]);
    let mut payload = infinite_db::validate::encode_place_lanes(Some(2));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key));
    edge(KIND_PLACE, raw, container, child)
        .with_endpoints(vec![
            Endpoint::new(Role::new("container"), id(container)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("child"), id(child)).with_polarity(Polarity::Head),
        ])
        .with_payload(payload)
}

pub fn admit_chart(db: &InfiniteDb, container: u128) {
    let axes = vec![AxisSpec { max_bits: 16 }, AxisSpec { max_bits: 16 }];
    db.inner()
        .catalog()
        .admit_chart(id(container), ChartSpec { axes })
        .unwrap();
}

/// A claim as the reader sees it, without a database.
pub fn legacy(claim: Claim) -> Claim {
    claim.at_revision(RevisionId::legacy(1))
}

pub fn seal(db: &InfiniteDb) -> SealedCut {
    db.seal(Duration::from_secs(60)).unwrap()
}

pub fn load(db: &InfiniteDb, claims: Vec<Claim>, batch: usize) -> WriteSession {
    let session = db.open_session().unwrap();
    for chunk in claims.chunks(batch) {
        db.assert_claims(&session, chunk.to_vec()).unwrap();
        db.commit(&session).unwrap();
    }
    db.wait_indexes().unwrap();
    session
}

/// Milliseconds `f` takes, and what it returns.
pub fn time<T>(f: impl FnOnce() -> T) -> (f64, T) {
    let start = Instant::now();
    let out = black_box(f());
    (start.elapsed().as_secs_f64() * 1e3, out)
}

pub fn ms<T>(f: impl FnOnce() -> T) -> f64 {
    time(f).0
}

/// Median of up to `reps` runs, fewer when they are slow.
pub fn median<T>(reps: usize, mut f: impl FnMut() -> T) -> f64 {
    let start = Instant::now();
    let mut times = Vec::new();
    while times.len() < reps && (times.is_empty() || start.elapsed() < Duration::from_secs(1)) {
        times.push(ms(&mut f));
    }
    percentile(&mut times, 0.5)
}

pub fn percentile(times: &mut [f64], at: f64) -> f64 {
    times.sort_by(f64::total_cmp);
    let last = times.len().saturating_sub(1);
    times
        .get((last as f64 * at).round() as usize)
        .copied()
        .unwrap_or(0.0)
}

pub fn rss_mib() -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|rest| rest.split_whitespace().next()?.parse::<f64>().ok())
        .unwrap_or(0.0)
        / 1024.0
}

/// MiB the program holds, without what the allocator keeps for later. Zero
/// where glibc cannot be asked.
pub fn held_mib() -> f64 {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        #[repr(C)]
        #[derive(Default)]
        struct MallInfo2 {
            sizes: [usize; 10],
        }
        unsafe extern "C" {
            fn mallinfo2() -> MallInfo2;
        }
        // SAFETY: glibc 2.33 and later; no arguments and a plain result.
        let info = unsafe { mallinfo2() };
        let (mapped, in_use) = (info.sizes[4], info.sizes[7]);
        (mapped + in_use) as f64 / (1 << 20) as f64
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    0.0
}

pub fn dir_bytes(path: &std::path::Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| match entry.metadata() {
            Ok(meta) if meta.is_dir() => dir_bytes(&entry.path()),
            Ok(meta) => meta.len(),
            Err(_) => 0,
        })
        .sum()
}

/// splitmix64: the same seed gives the same run everywhere.
#[derive(Clone)]
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    pub fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Skewed pick in `0..n`: small numbers are far more likely.
    pub fn skewed(&mut self, n: u64) -> u64 {
        ((n as f64).powf(self.unit()) - 1.0) as u64
    }
}

pub struct Ladder {
    only: String,
    pub flagged: Vec<String>,
}

impl Ladder {
    pub fn new(only: &str) -> Self {
        Self {
            only: only.to_string(),
            flagged: Vec::new(),
        }
    }

    /// Run `f` at each size. `f` returns named times in milliseconds. A
    /// column is flagged when the last doubling cost more than 2^1.5 and
    /// the time is above noise.
    pub fn run(
        &mut self,
        name: &str,
        sizes: &[usize],
        f: impl Fn(usize) -> Vec<(&'static str, f64)>,
    ) {
        if self.only != "all" && !self.only.split(',').any(|part| part == name) {
            return;
        }
        println!("\n## {name}");
        let mut before: Option<(usize, Vec<(&str, f64)>)> = None;
        let mut slopes = Vec::new();
        for &n in sizes {
            let start = Instant::now();
            let row = f(n);
            slopes = row
                .iter()
                .enumerate()
                .map(|(i, (_, now))| {
                    let (m, old) = before.as_ref()?;
                    Some((now / old[i].1).ln() / (n as f64 / *m as f64).ln())
                })
                .collect();
            let text: Vec<String> = row
                .iter()
                .zip(&slopes)
                .map(|((what, now), slope)| match slope {
                    Some(slope) => format!("{what} {now:.3} ms (x^{slope:.1})"),
                    None => format!("{what} {now:.3} ms"),
                })
                .collect();
            println!("n={n:>8}  {}", text.join("  |  "));
            before = Some((n, row));
            if start.elapsed() > Duration::from_secs(10) {
                println!("  (stopped: over budget)");
                break;
            }
        }
        let Some((n, row)) = before else { return };
        for ((what, now), slope) in row.iter().zip(&slopes) {
            if slope.is_some_and(|slope| slope > 1.5) && *now > 5.0 {
                let slope = slope.unwrap();
                self.flagged
                    .push(format!("{name} / {what}: x^{slope:.1}, {now:.0} ms at {n}"));
            }
        }
    }
}
