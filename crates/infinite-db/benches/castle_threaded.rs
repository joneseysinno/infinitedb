//! Review harness: concurrent writer threads,
//! live index readers with latency percentiles, time to derivation catch-up,
//! and brute-force checks for incidence and chart.
//! args: <file.ifc|synthetic:N> <writers> <batch> <reader 0|1> <places 0|1> [limit]
use std::collections::{BTreeSet, HashMap};
use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::sealed_cut::ReadView;
use infinite_db::{Claim, InfiniteDb as Database, NodeId, OpenOptions, RevisionId, SpaceId};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;

fn pct(v: &mut [Duration], p: f64) -> Duration {
    if v.is_empty() {
        return Duration::ZERO;
    }
    v.sort();
    v[((v.len() as f64 - 1.0) * p) as usize]
}

fn cell(bits: &str) -> VectorKey {
    let flags: Vec<bool> = bits.chars().map(|c| c == '1').collect();
    VectorKey::new((0..3).map(|_| Lane::from_bools(&flags, false)).collect())
}

fn place_key(c: &Claim) -> Option<VectorKey> {
    if c.kind().as_str() != "place" {
        return None;
    }
    let pre = infinite_db::validate::encode_place_lanes(Some(3)).len();
    infinite_db_vkey::codec::decode(&c.payload()[pre..]).ok()
}

fn main() {
    let a: Vec<String> = env::args().skip(1).filter(|s| s != "--bench").collect();
    let path = &a[0];
    let writers: usize = a[1].parse().unwrap();
    let batch: usize = a[2].parse().unwrap();
    let reader = a[3] != "0";
    let places = a[4] != "0";
    let limit: usize = a.get(5).and_then(|s| s.parse().ok()).unwrap_or(usize::MAX);
    let claims = Arc::new(if let Some(raw) = path.strip_prefix("synthetic:") {
        synthetic_claims(raw.parse().unwrap())
    } else {
        let text = std::fs::read_to_string(path).unwrap();
        parse_step(&text, limit, places)
    });
    if env::var("ID_COLLISIONS").is_ok() {
        let mut seen: HashMap<NodeId, usize> = HashMap::new();
        for c in claims.iter() {
            *seen.entry(c.id()).or_default() += 1;
        }
        println!("claims {} distinct ids {}", claims.len(), seen.len());
        return;
    }
    if env::var("TRIE_ONLY").is_ok() {
        let keys: Vec<VectorKey> = claims.iter().filter_map(place_key).collect();
        let uniq: BTreeSet<Vec<u8>> = keys.iter().map(infinite_db_vkey::codec::encode).collect();
        println!("place keys {} unique {}", keys.len(), uniq.len());
        for budget in [64usize, 1024] {
            let mut t = infinite_db_vkey::trie::Trie::new(budget);
            for k in &keys {
                t.insert(k.clone()).unwrap();
            }
            for bits in ["1", "0", "11", "11111111", "10", "01"] {
                let q = cell(bits);
                let brute = uniq
                    .iter()
                    .map(|b| infinite_db_vkey::codec::decode(b).unwrap())
                    .filter(|k| infinite_db_vkey::scalar::contains(&q, k))
                    .count();
                let got: BTreeSet<Vec<u8>> = t
                    .candidates(&q)
                    .iter()
                    .filter(|k| infinite_db_vkey::scalar::contains(&q, k))
                    .map(infinite_db_vkey::codec::encode)
                    .collect();
                let got = got.len();
                println!(
                    "budget={budget} cell={bits:>8} brute={brute} trie={got} {}",
                    if brute == got { "OK" } else { "MISMATCH" }
                );
            }
        }
        return;
    }
    // hot nodes for incidence probes
    let mut refs: HashMap<NodeId, usize> = HashMap::new();
    for c in claims.iter() {
        for e in c.endpoints() {
            if e.polarity() == Polarity::Head {
                *refs.entry(e.node()).or_default() += 1;
            }
        }
    }
    let mut hot: Vec<(usize, NodeId)> = refs.iter().map(|(n, k)| (*k, *n)).collect();
    hot.sort_by(|x, y| y.cmp(x));
    let hot: Vec<NodeId> = hot.iter().take(5).map(|x| x.1).collect();
    let probe_ids: Arc<Vec<NodeId>> = Arc::new(claims.iter().step_by(97).map(|c| c.id()).collect());
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        OpenOptions {
            shard_count: 8,
            ..OpenOptions::default()
        },
    )
    .unwrap();
    if places {
        db.inner()
            .catalog()
            .admit_chart(
                NodeId::from_raw(1),
                ChartSpec {
                    axes: vec![AxisSpec { max_bits: 16 }; 3],
                },
            )
            .unwrap();
    }
    let db = Arc::new(db);
    let stop = Arc::new(AtomicBool::new(false));
    let hot_a = Arc::new(hot.clone());
    let rd = reader.then(|| {
        let (db, stop, probe, hot) = (db.clone(), stop.clone(), probe_ids.clone(), hot_a.clone());
        thread::spawn(move || {
            let (mut f, mut i, mut ch) = (Vec::new(), Vec::new(), Vec::new());
            let mut k = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let id = probe[k % probe.len()];
                let t = Instant::now();
                let _ = db.fetch(id, ReadView::Live);
                f.push(t.elapsed());
                let t = Instant::now();
                let _ = db.incident(hot[k % hot.len()], None, None, ReadView::Live);
                i.push(t.elapsed());
                if places && k % 20 == 0 {
                    let t = Instant::now();
                    let _ = db.chart_cell(NodeId::from_raw(1), &cell("0110"), ReadView::Live);
                    ch.push(t.elapsed());
                }
                k += 1;
            }
            (f, i, ch, k)
        })
    });
    let started = Instant::now();
    let mut hs = Vec::new();
    for w in 0..writers {
        let (db, claims) = (db.clone(), claims.clone());
        hs.push(thread::spawn(move || {
            let s = db.open_session().unwrap();
            let mut times = Vec::new();
            for (idx, chunk) in claims.chunks(batch).enumerate() {
                if idx % writers != w {
                    continue;
                }
                for c in chunk {
                    db.assert_claim(&s, c.clone()).unwrap();
                }
                let t = Instant::now();
                db.commit(&s).unwrap();
                times.push(t.elapsed());
            }
            times
        }));
    }
    let mut times: Vec<Duration> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    let t_commit = started.elapsed();
    let cut = db.seal(Duration::from_secs(600)).expect("seal");
    let t_caught = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    let n = claims.len();
    println!(
        "claims={n} writers={writers} commits_done={:.2}s caught_up={:.2}s rate_to_caught_up={:.0}/s commit p50={:?} p99={:?}",
        t_commit.as_secs_f64(),
        t_caught.as_secs_f64(),
        n as f64 / t_caught.as_secs_f64(),
        pct(&mut times, 0.5),
        pct(&mut times, 0.99)
    );
    if let Some(h) = rd {
        let (mut f, mut i, mut ch, k) = h.join().unwrap();
        println!(
            "reader iters={k} fetch p50={:?} p99={:?} incident p50={:?} p99={:?} chart p50={:?} p99={:?} max={:?}",
            pct(&mut f, 0.5),
            pct(&mut f, 0.99),
            pct(&mut i, 0.5),
            pct(&mut i, 0.99),
            pct(&mut ch, 0.5),
            pct(&mut ch, 0.99),
            pct(&mut ch, 1.0)
        );
    }
    // correctness: incidence
    for node in &hot {
        let brute: BTreeSet<(NodeId, u8)> = claims
            .iter()
            .flat_map(|c| {
                c.endpoints()
                    .iter()
                    .filter(|e| e.node() == *node)
                    .map(move |e| (c.id(), e.polarity() as u8))
            })
            .collect();
        let live: BTreeSet<(NodeId, u8)> = db
            .incident(*node, None, None, ReadView::Live)
            .unwrap()
            .into_iter()
            .map(|(c, p)| (c, p as u8))
            .collect();
        let sealed: BTreeSet<(NodeId, u8)> = db
            .inner()
            .incident_sealed(*node, None, None, &cut)
            .unwrap()
            .into_iter()
            .map(|(c, p)| (c, p as u8))
            .collect();
        println!(
            "incidence node refs={} brute={} live={} sealed={} {}",
            refs.get(node).copied().unwrap_or(0),
            brute.len(),
            live.len(),
            sealed.len(),
            if brute == live && brute == sealed {
                "OK"
            } else {
                "MISMATCH"
            }
        );
    }
    if places {
        let keys: Vec<(NodeId, VectorKey)> = claims
            .iter()
            .filter_map(|c| place_key(c).map(|k| (c.id(), k)))
            .collect();
        for bits in ["01", "0110", "1", "11111111", "0", ""] {
            let q = cell(bits);
            let brute: BTreeSet<NodeId> = keys
                .iter()
                .filter(|(_, k)| infinite_db_vkey::scalar::contains(&q, k))
                .map(|x| x.0)
                .collect();
            let t = Instant::now();
            let live: BTreeSet<NodeId> = db
                .chart_cell(NodeId::from_raw(1), &q, ReadView::Live)
                .unwrap()
                .into_iter()
                .collect();
            let tl = t.elapsed();
            let t = Instant::now();
            let sealed: BTreeSet<NodeId> = db
                .inner()
                .chart_cell_sealed(NodeId::from_raw(1), &q, &cut)
                .unwrap()
                .into_iter()
                .collect();
            let ts = t.elapsed();
            println!(
                "chart cell={bits:>8} brute={} live={} ({tl:?}) sealed={} ({ts:?}) {}",
                brute.len(),
                live.len(),
                sealed.len(),
                if brute == live && brute == sealed {
                    "OK"
                } else {
                    "MISMATCH"
                }
            );
        }
    }
    let _ = RevisionId::ZERO;
    let _ = SpaceId(1);
}

fn synthetic_claims(n: usize) -> Vec<Claim> {
    (0..n)
        .map(|index| {
            let id = (index as u128) + 1;
            Claim::new(
                NodeId::from_raw(id),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("member"),
            )
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("n"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("n"), NodeId::from_raw((index % 64) as u128 + 2))
                    .with_polarity(Polarity::Head),
            ])
            .with_payload(vec![7; 48])
        })
        .collect()
}

fn splitmix(n: u128) -> u128 {
    let mut z = (n as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    (z ^ (z >> 31)) as u128
}

fn parse_step(text: &str, limit: usize, places: bool) -> Vec<Claim> {
    let bytes = text.as_bytes();
    let mut index = 0;
    let mut out = Vec::new();
    while index < bytes.len() && out.len() < limit {
        if bytes[index] != b'#' {
            index += 1;
            continue;
        }
        let start = index;
        index += 1;
        let num_start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if index == num_start {
            continue;
        }
        let step: u64 = std::str::from_utf8(&bytes[num_start..index])
            .ok()
            .and_then(|text| text.parse().ok())
            .unwrap_or(0);
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        if index >= bytes.len() || bytes[index] != b'=' {
            continue;
        }
        index += 1;
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        let type_start = index;
        while index < bytes.len() && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
        {
            index += 1;
        }
        let kind = std::str::from_utf8(&bytes[type_start..index]).unwrap_or("entity");
        let args = take_args(bytes, &mut index);
        let id = NodeId::from_raw(splitmix(step as u128));
        let mut endpoints =
            vec![Endpoint::new(Role::new("self"), id).with_polarity(Polarity::Tail)];
        for reference in step_refs(&args) {
            endpoints.push(
                Endpoint::new(Role::new("ref"), NodeId::from_raw(splitmix(reference)))
                    .with_polarity(Polarity::Head),
            );
        }
        if endpoints.len() == 1 {
            endpoints.push(Endpoint::new(Role::new("ref"), id).with_polarity(Polarity::Head));
        }
        let point = if places && kind.eq_ignore_ascii_case("IfcCartesianPoint") {
            point_key(&args)
        } else {
            None
        };
        out.push(
            Claim::new(id, RevisionId::ZERO, SpaceId(1), Kind::new(kind))
                .with_directionality(Directionality::Directed)
                .with_endpoints(endpoints)
                .with_payload(args.into_bytes()),
        );
        if let Some(key) = point {
            out.push(place_claim(out.len() as u128 + 1, key));
        }
        let _ = start;
    }
    out
}

fn take_args(bytes: &[u8], index: &mut usize) -> String {
    while *index < bytes.len() && bytes[*index] != b'(' {
        *index += 1;
    }
    if *index >= bytes.len() {
        return String::new();
    }
    let start = *index;
    let mut depth = 0i32;
    let mut quote = false;
    while *index < bytes.len() {
        let byte = bytes[*index];
        *index += 1;
        if quote {
            if byte == b'\'' {
                quote = false;
            }
            continue;
        }
        match byte {
            b'\'' => quote = true,
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            _ => {}
        }
    }
    String::from_utf8_lossy(&bytes[start..*index]).into_owned()
}

fn step_refs(args: &str) -> Vec<u128> {
    let bytes = args.as_bytes();
    let mut refs = Vec::new();
    let mut index = 0;
    let mut quote = false;
    while index < bytes.len() {
        if quote {
            if bytes[index] == b'\'' {
                quote = false;
            }
            index += 1;
            continue;
        }
        if bytes[index] == b'\'' {
            quote = true;
            index += 1;
            continue;
        }
        if bytes[index] == b'#' {
            index += 1;
            let start = index;
            while index < bytes.len() && bytes[index].is_ascii_digit() {
                index += 1;
            }
            if let Ok(value) = std::str::from_utf8(&bytes[start..index])
                .unwrap_or("")
                .parse::<u128>()
            {
                refs.push(value);
            }
            continue;
        }
        index += 1;
    }
    refs
}

fn point_key(args: &str) -> Option<VectorKey> {
    let mut numbers = Vec::new();
    let mut current = String::new();
    for ch in args.chars() {
        if ch.is_ascii_digit() || ch == '.' || ch == '-' {
            current.push(ch);
        } else if !current.is_empty() {
            if let Ok(value) = current.parse::<f64>() {
                numbers.push(value);
            }
            current.clear();
        }
    }
    if numbers.len() < 3 {
        return None;
    }
    let lanes = numbers
        .into_iter()
        .take(3)
        .map(|value| {
            let bits = (value.clamp(0.0, 1.0) * 65535.0) as u16;
            let flags: Vec<bool> = (0..16)
                .rev()
                .map(|shift| (bits >> shift) & 1 == 1)
                .collect();
            Lane::from_bools(&flags, true)
        })
        .collect();
    Some(VectorKey::new(lanes))
}

fn place_claim(id: u128, key: VectorKey) -> Claim {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(3));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key));
    // A separate id space: entity ids are splitmix(#n) of small integers too.
    let id = id | (1u128 << 62);
    Claim::new(
        NodeId::from_raw(splitmix(id)),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("place"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
        Endpoint::new(
            Role::new("child"),
            NodeId::from_raw(splitmix(id.wrapping_add(9))),
        )
        .with_polarity(Polarity::Head),
    ])
    .with_payload(payload)
}
