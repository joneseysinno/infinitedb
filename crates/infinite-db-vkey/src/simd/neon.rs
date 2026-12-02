//! NEON batch containment. Same results as the scalar fast path.

use crate::key::Lane;
use crate::soa::LaneBatch;

#[cfg(target_arch = "aarch64")]
pub fn batch_contains_neon(query: &Lane, batch: &LaneBatch) -> Vec<bool> {
    use core::arch::aarch64::*;
    let n = batch.len();
    let mut mask = vec![false; n];
    if query.len_bits > 64 {
        return mask;
    }
    // NEON has 128-bit vectors: two u64 lanes. The compare is the same predicate
    // as AVX2, applied two at a time, with the scalar tail.
    let qmask = if query.len_bits == 0 {
        0u64
    } else if query.len_bits >= 64 {
        !0u64
    } else {
        !0u64 << (64 - query.len_bits)
    };
    let qbits = query.bits & qmask;
    let mut i = 0;
    unsafe {
        let qbits_v = vdupq_n_u64(qbits);
        let qmask_v = vdupq_n_u64(qmask);
        while i + 2 <= n {
            let raw = vld1q_u64(batch.bits[i..].as_ptr());
            let masked = vandq_u64(raw, qmask_v);
            let cmp = vceqq_u64(masked, qbits_v);
            let extracted = vgetq_lane_u64(cmp, 0);
            let extracted1 = vgetq_lane_u64(cmp, 1);
            for (lane, eq_word) in [extracted, extracted1].into_iter().enumerate() {
                let len = batch.len[i + lane];
                let eq = eq_word == !0u64;
                let len_ok = query.len_bits <= len && len <= 64;
                let closed_ok = !query.closed || query.len_bits == len;
                let empty_ok = query.len_bits == 0 && len <= 64;
                mask[i + lane] = (empty_ok || (eq && len_ok)) && closed_ok && len <= 64;
            }
            i += 2;
        }
    }
    for j in i..n {
        mask[j] = crate::soa::fast_contains(query, batch.bits[j], batch.len[j], batch.closed[j]);
    }
    mask
}

#[cfg(not(target_arch = "aarch64"))]
pub fn batch_contains_neon(query: &Lane, batch: &LaneBatch) -> Vec<bool> {
    let _ = (query, batch);
    Vec::new()
}
