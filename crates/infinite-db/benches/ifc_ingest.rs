//! IFC ingest harness and the O(N²) gate.
//!
//! `cargo bench --bench ifc_ingest` runs synthetic claims at
//! 1, 2, 4, and `available_parallelism` sessions and asserts that a commit
//! at 90% fill is at most twice a commit at 10% fill.
//!
//! With arguments it parses a STEP file:
//! `<file.ifc> <sessions> <limit> <batch> <reader 0|1> [shards] [places 0|1]`
//! `SKIP_SEALED=1` skips sealed reads. `CELL=<bits>` sets the chart cell width.

use std::env;
use std::thread;
use std::time::{Duration, Instant};

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::{Claim, Database, NodeId, OpenOptions, RevisionId, SpaceId};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() {
        let widths = session_widths();
        for sessions in widths {
            let (early, late, claims) = measure(sessions, 4_000, 200, 4);
            println!(
                "sessions={sessions} claims={claims} commit@10%={early:?} commit@90%={late:?}"
            );
            assert!(
                late <= early.saturating_mul(2) + Duration::from_millis(2),
                "O(N²) gate failed at {sessions} sessions: 90% {late:?} vs 10% {early:?}"
            );
        }
        return;
    }
    let path = &args[0];
    let sessions: usize = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(1);
    let limit: usize = args
        .get(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(usize::MAX);
    let batch: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(1_000);
    let reader = args.get(4).is_some_and(|s| s != "0");
    let shards: usize = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(8);
    let places = args.get(6).is_some_and(|s| s != "0");
    let text = std::fs::read_to_string(path).expect("ifc file");
    let claims = parse_step(&text, limit, places);
    println!("parsed {} claims from {path}", claims.len());
    let started = Instant::now();
    let times = ingest(&claims, sessions, batch, shards, reader, places);
    println!("ingested in {:?}", started.elapsed());
    if times.len() >= 10 {
        let early = median_band(&times, 1, 10);
        let late = median_band(&times, 9, 10);
        assert!(
            late <= early.saturating_mul(2) + Duration::from_millis(2),
            "release gate failed: commit at 90% fill {late:?} exceeded 2× the commit at 10% fill {early:?}"
        );
    }
}

fn median_band(times: &[Duration], numer: usize, denom: usize) -> Duration {
    let center = times.len() * numer / denom;
    let width = (times.len() / 10).max(3);
    let start = center.saturating_sub(width / 2);
    let end = (start + width).min(times.len());
    let start = end.saturating_sub(width);
    let mut window = times[start..end].to_vec();
    window.sort();
    window[window.len() / 2]
}

fn session_widths() -> Vec<usize> {
    let mut widths = vec![1usize, 2, 4];
    let n = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if !widths.contains(&n) {
        widths.push(n);
    }
    widths
}

fn measure(
    sessions: usize,
    total: usize,
    batch: usize,
    shards: usize,
) -> (Duration, Duration, usize) {
    let claims: Vec<Claim> = (1..=total as u128).map(synthetic).collect();
    let times = ingest(&claims, sessions, batch, shards, false, false);
    let early = median_band(&times, 1, 10);
    let late = median_band(&times, 9, 10);
    (early, late, claims.len())
}

fn ingest(
    claims: &[Claim],
    sessions: usize,
    batch: usize,
    shards: usize,
    reader: bool,
    places: bool,
) -> Vec<Duration> {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open_with(
        dir.path(),
        OpenOptions {
            shard_count: shards.max(1),
            ..OpenOptions::default()
        },
    )
    .expect("open");
    if places {
        db.catalog()
            .admit_chart(
                NodeId::from_raw(1),
                ChartSpec {
                    axes: vec![
                        AxisSpec { max_bits: 16 },
                        AxisSpec { max_bits: 16 },
                        AxisSpec { max_bits: 16 },
                    ],
                },
            )
            .expect("chart");
    }
    let db = std::sync::Arc::new(db);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader_thread = reader.then(|| {
        let db = std::sync::Arc::clone(&db);
        let stop = std::sync::Arc::clone(&stop);
        thread::spawn(move || {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = db.query(SpaceId(1)).len();
            }
        })
    });
    let mut writers = Vec::new();
    for _ in 0..sessions.max(1) {
        writers.push(db.open_session().expect("session"));
    }
    let mut times = Vec::new();
    for (index, chunk) in claims.chunks(batch.max(1)).enumerate() {
        let session = &writers[index % writers.len()];
        for claim in chunk {
            db.assert_claim(session, claim.clone()).expect("assert");
        }
        let durable = db.sync_session_wal(session).expect("sync");
        let started = Instant::now();
        db.commit_session_intent(session, &durable).expect("commit");
        times.push(started.elapsed());
    }
    if env::var("SKIP_SEALED").ok().as_deref() != Some("1") && places {
        let _ = db.presence(
            NodeId::from_raw(1),
            &infinite_db::SealedCut::at_ceiling(RevisionId::legacy(1)),
        );
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    if let Some(handle) = reader_thread {
        let _ = handle.join();
    }
    times
}

fn synthetic(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(splitmix(id)),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("ifc"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("self"), NodeId::from_raw(splitmix(id)))
            .with_polarity(Polarity::Tail),
        Endpoint::new(
            Role::new("ref"),
            NodeId::from_raw(splitmix(id.wrapping_add(1))),
        )
        .with_polarity(Polarity::Head),
    ])
    .with_payload(format!("#{id}").into_bytes())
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
