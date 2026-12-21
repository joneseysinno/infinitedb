//! `ifcbench sizes`: where a claim's bytes go, and what block-level packing
//! would save (claim format audit, CF6). Nothing is written to a database.

use std::collections::HashMap;

use infinite_db::claim::Claim;
use infinite_db::claim_codec::encode_claim;

use crate::model::{Converter, Model};

const PAGE: usize = 16 * 1024;

#[derive(Default)]
struct Tally {
    claims: u64,
    canonical: u64,
    kind: u64,
    role: u64,
    payload: u64,
    tags: u64,
    endpoints: u64,
}

pub fn report(model: &Model) {
    let indices: Vec<usize> = (0..model.entities().len()).collect();
    let mut claims = Converter::new(model).claims(&indices);
    // Revisions are 16 bytes whatever their value, so ZERO measures true.
    // Block order is by id.
    claims.sort_by_key(|claim| (claim.id(), claim.revision()));
    let mut t = Tally::default();
    let mut encoded = Vec::with_capacity(claims.len());
    for claim in &claims {
        let bytes = encode_claim(claim);
        t.claims += 1;
        t.canonical += bytes.len() as u64;
        t.kind += claim.kind().as_str().len() as u64;
        t.payload += claim.payload().len() as u64;
        t.tags += tag_bytes(claim);
        t.endpoints += claim.endpoints().len() as u64;
        for endpoint in claim.endpoints() {
            t.role += endpoint.role().as_str().len() as u64;
        }
        encoded.push(bytes);
    }
    let fixed = t.canonical - t.kind - t.role - t.payload - t.tags;
    let per = |n: u64| n as f64 / t.claims as f64;
    println!(
        "claims {}, endpoints {} ({:.2}/claim)",
        t.claims,
        t.endpoints,
        per(t.endpoints)
    );
    println!(
        "canonical bytes {} ({:.1} B/claim)",
        t.canonical,
        per(t.canonical)
    );
    println!(
        "  kind strings  {:>12} ({:>5.1} B/claim, {:>4.1}%)",
        t.kind,
        per(t.kind),
        pct(t.kind, t.canonical)
    );
    println!(
        "  role strings  {:>12} ({:>5.1} B/claim, {:>4.1}%)",
        t.role,
        per(t.role),
        pct(t.role, t.canonical)
    );
    println!(
        "  payload       {:>12} ({:>5.1} B/claim, {:>4.1}%)",
        t.payload,
        per(t.payload),
        pct(t.payload, t.canonical)
    );
    println!(
        "  tags          {:>12} ({:>5.1} B/claim, {:>4.1}%)",
        t.tags,
        per(t.tags),
        pct(t.tags, t.canonical)
    );
    println!(
        "  fixed fields  {:>12} ({:>5.1} B/claim, {:>4.1}%)",
        fixed,
        per(fixed),
        pct(fixed, t.canonical)
    );

    // Dictionary and varint packing, estimated field by field.
    let packed: u64 = claims.iter().map(packed_estimate).sum();
    println!(
        "dictionary + varint packing (estimate): {} ({:.1} B/claim, {:.2}x)",
        packed,
        per(packed),
        t.canonical as f64 / packed as f64
    );

    // Page compression over the canonical records, 16 KiB pages.
    let pages = paginate(&encoded);
    let (mut lz4, mut deflate) = (0u64, 0u64);
    let t0 = std::time::Instant::now();
    for page in &pages {
        lz4 += lz4_flex::block::compress(page).len() as u64 + 8;
    }
    let lz4_time = t0.elapsed();
    let t0 = std::time::Instant::now();
    for page in &pages {
        deflate += miniz_oxide::deflate::compress_to_vec(page, 1).len() as u64 + 8;
    }
    let deflate_time = t0.elapsed();
    let raw: u64 = pages.iter().map(|p| p.len() as u64).sum();
    let t0 = std::time::Instant::now();
    for page in &pages {
        let c = lz4_flex::block::compress(page);
        let _ = lz4_flex::block::decompress(&c, page.len()).unwrap();
    }
    let lz4_round = t0.elapsed();
    println!(
        "pages {} of {} KiB, {} raw bytes",
        pages.len(),
        PAGE / 1024,
        raw
    );
    println!(
        "  lz4      {} ({:.1} B/claim, {:.2}x), compress {:.0} MB/s, round trip {:.1} us/page",
        lz4,
        per(lz4),
        raw as f64 / lz4 as f64,
        raw as f64 / 1e6 / lz4_time.as_secs_f64(),
        lz4_round.as_secs_f64() * 1e6 / pages.len() as f64
    );
    println!(
        "  deflate1 {} ({:.1} B/claim, {:.2}x), compress {:.0} MB/s",
        deflate,
        per(deflate),
        raw as f64 / deflate as f64,
        raw as f64 / 1e6 / deflate_time.as_secs_f64()
    );
}

fn pct(n: u64, of: u64) -> f64 {
    100.0 * n as f64 / of as f64
}

fn tag_bytes(claim: &Claim) -> u64 {
    // Each tag is (u32 id, u64 value) in the codec, plus a length word.
    let mut n = 4 + claim.tags().len() as u64 * 12;
    for endpoint in claim.endpoints() {
        n += 4 + endpoint.tags().len() as u64 * 12;
    }
    n
}

fn varint(n: u64) -> u64 {
    (64 - n.max(1).leading_zeros() as u64).div_ceil(7)
}

/// A packed record: version, id 16, revision as varint deltas (~4), scope,
/// kind index, flags, varint lengths and counts, roles by index, tags as
/// varints, payload as is.
fn packed_estimate(claim: &Claim) -> u64 {
    let mut n = 1 + 16 + 4 + varint(claim.scope().0) + 2 + 1;
    n += varint(claim.endpoints().len() as u64);
    for endpoint in claim.endpoints() {
        n += 1 + 16 + 1 + varint(endpoint.tags().len() as u64);
        n += endpoint
            .tags()
            .iter()
            .map(|(tag, value)| varint(u64::from(tag.0)) + varint(value))
            .sum::<u64>();
    }
    n += varint(claim.tags().len() as u64)
        + claim
            .tags()
            .iter()
            .map(|(tag, value)| varint(u64::from(tag.0)) + varint(value))
            .sum::<u64>();
    n += varint(claim.payload().len() as u64) + claim.payload().len() as u64;
    n += 2; // provenance flags, valid_to flag
    n
}

fn paginate(records: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut pages = Vec::new();
    let mut page = Vec::new();
    for record in records {
        page.extend_from_slice(&(record.len() as u32).to_le_bytes());
        page.extend_from_slice(record);
        if page.len() >= PAGE {
            pages.push(std::mem::take(&mut page));
        }
    }
    if !page.is_empty() {
        pages.push(page);
    }
    pages
}

#[allow(dead_code)]
fn kinds_used(claims: &[Claim]) -> usize {
    let mut kinds: HashMap<&str, ()> = HashMap::new();
    for claim in claims {
        kinds.insert(claim.kind().as_str(), ());
    }
    kinds.len()
}
