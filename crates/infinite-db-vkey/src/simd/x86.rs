//! AVX2 batch containment. Each result equals [`crate::soa::fast_contains`].

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::Lane;
use crate::soa::LaneBatch;

/// Batch containment using AVX2.
///
/// # Safety
///
/// The caller must only call this when the CPU supports AVX2. The function is
/// compiled with that feature enabled and runs AVX2 instructions.
#[target_feature(enable = "avx2")]
pub unsafe fn batch_contains_avx2(query: &Lane, batch: &LaneBatch) -> Vec<bool> {
    unsafe { batch_contains_avx2_inner(query, batch) }
}

#[allow(unused_unsafe)]
#[target_feature(enable = "avx2")]
unsafe fn batch_contains_avx2_inner(query: &Lane, batch: &LaneBatch) -> Vec<bool> {
    #[cfg(target_arch = "x86_64")]
    {
        use core::arch::x86_64::*;
        let n = batch.len();
        let mut mask = vec![false; n];
        if query.len_bits > 64 {
            return mask;
        }
        let qmask = if query.len_bits == 0 {
            0u64
        } else if query.len_bits >= 64 {
            !0u64
        } else {
            !0u64 << (64 - query.len_bits)
        };
        let qbits = query.bits & qmask;
        let (qbits_v, qmask_v) = unsafe {
            (
                _mm256_set1_epi64x(qbits as i64),
                _mm256_set1_epi64x(qmask as i64),
            )
        };
        let mut i = 0;
        while i + 4 <= n {
            let bits = unsafe {
                let raw = _mm256_loadu_si256(batch.bits[i..].as_ptr() as *const __m256i);
                let masked = _mm256_and_si256(raw, qmask_v);
                let cmp = _mm256_cmpeq_epi64(masked, qbits_v);
                _mm256_movemask_pd(_mm256_castsi256_pd(cmp))
            };
            for lane in 0..4 {
                let eq = (bits >> lane) & 1 == 1;
                let len = batch.len[i + lane];
                let len_ok = query.len_bits <= len && len <= 64;
                let closed_ok = !query.closed || query.len_bits == len;
                let empty_ok = query.len_bits == 0 && len <= 64;
                mask[i + lane] = (empty_ok || (eq && len_ok)) && closed_ok && len <= 64;
            }
            i += 4;
        }
        let mut j = i;
        while j < n {
            mask[j] =
                crate::soa::fast_contains(query, batch.bits[j], batch.len[j], batch.closed[j]);
            j += 1;
        }
        mask
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        let _ = (query, batch);
        Vec::new()
    }
}
