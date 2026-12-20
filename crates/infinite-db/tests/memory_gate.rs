//! Peak resident set per claim must stay near the recorded baseline.
//!
//! `imbl::Vector` values passed every other gate and still allocated a full
//! chunk for a one-row list. This is the check that would have failed.
//! The baseline is process peak RSS for the same 100k-claim ingest as
//! `reader_clone_gate`, divided by the claim count, measured in release.
//! Run it from `scripts/check.sh`. `cargo test` skips it.

use std::env;
use std::sync::Arc;
use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::{Claim, InfiniteDb, NodeId, RevisionId, SpaceId};

/// Bytes of peak RSS per claim. Release, 100_000 claims, this ingest:
/// VmHWM 305_483_776 (3_054 bytes/claim) on Linux, after claims became
/// shared bodies and long index lists became persistent vectors. The first
/// baseline was 4_001 on Windows; Linux had drifted to 7_435 before that
/// change. The assertion allows 1.2×. Re-record this constant when the
/// ingest or the measured machine changes; do not raise it to silence a
/// regression.
const BASELINE_BYTES_PER_CLAIM: u64 = 3_054;

fn claims(n: usize) -> Vec<Claim> {
    (0..n)
        .map(|index| {
            Claim::new(
                NodeId::from_raw(index as u128 + 1),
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

fn peak_rss_bytes() -> u64 {
    #[cfg(windows)]
    {
        windows_peak_working_set()
    }
    #[cfg(target_os = "linux")]
    {
        linux_vm_hwm()
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        0
    }
}

#[cfg(windows)]
fn windows_peak_working_set() -> u64 {
    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut core::ffi::c_void;
    }

    #[link(name = "psapi")]
    unsafe extern "system" {
        fn GetProcessMemoryInfo(
            process: *mut core::ffi::c_void,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }

    unsafe {
        let mut counters = ProcessMemoryCounters {
            cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
            page_fault_count: 0,
            peak_working_set_size: 0,
            working_set_size: 0,
            quota_peak_paged_pool_usage: 0,
            quota_paged_pool_usage: 0,
            quota_peak_non_paged_pool_usage: 0,
            quota_non_paged_pool_usage: 0,
            pagefile_usage: 0,
            peak_pagefile_usage: 0,
        };
        let ok = GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, counters.cb);
        if ok == 0 {
            0
        } else {
            counters.peak_working_set_size as u64
        }
    }
}

#[cfg(target_os = "linux")]
fn linux_vm_hwm() -> u64 {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in status.lines() {
        let Some(rest) = line.strip_prefix("VmHWM:") else {
            continue;
        };
        let Some(kb) = rest.split_whitespace().next() else {
            continue;
        };
        let Ok(kb) = kb.parse::<u64>() else {
            continue;
        };
        return kb.saturating_mul(1024);
    }
    0
}

#[test]
#[ignore = "release gate; scripts/check.sh runs it"]
fn peak_rss_per_claim_stays_within_recorded_baseline() {
    let n = env::var("ID_MEMORY_GATE_CLAIMS")
        .ok()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(100_000);
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let session = db.open_session().unwrap();
    for chunk in claims(n).chunks(1_000) {
        db.assert_claims(&session, chunk.to_vec()).unwrap();
        db.commit(&session).unwrap();
    }
    db.seal(Duration::from_secs(120)).expect("seal");
    drop(db);

    let rss = peak_rss_bytes();
    assert!(rss > 0, "peak resident set is unavailable on this platform");
    let per_claim = rss / u64::try_from(n).unwrap();
    let limit = BASELINE_BYTES_PER_CLAIM.saturating_mul(12) / 10;
    println!(
        "claims={n} peak_rss={rss} bytes_per_claim={per_claim} baseline={BASELINE_BYTES_PER_CLAIM} limit={limit}"
    );
    assert!(
        per_claim <= limit,
        "peak RSS {per_claim} bytes/claim exceeded 1.2× recorded baseline {BASELINE_BYTES_PER_CLAIM}"
    );
}
