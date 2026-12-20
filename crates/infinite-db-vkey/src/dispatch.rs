//! Runtime dispatch. The scalar fast path is always available.

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::Lane;
use crate::soa::{LaneBatch, batch_contains_fast};

pub fn batch_contains(query: &Lane, batch: &LaneBatch) -> Vec<bool> {
    if query.len_bits > 64 {
        return crate::soa::batch_contains_long(query, batch);
    }
    #[cfg(all(feature = "std", target_arch = "x86_64"))]
    {
        if std::is_x86_feature_detected!("avx2") {
            return unsafe { crate::simd_x86::batch_contains_avx2(query, batch) };
        }
    }
    #[cfg(all(feature = "std", target_arch = "aarch64"))]
    {
        if std::arch::is_aarch64_feature_detected!("neon") {
            return crate::simd_neon::batch_contains_neon(query, batch);
        }
    }
    batch_contains_fast(query, batch)
}
