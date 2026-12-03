//! Struct-of-arrays batch layout: one array per lane field, across many keys.

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::Lane;

#[derive(Clone, Debug)]
pub struct LaneBatch {
    pub bits: Vec<u64>,
    pub len: Vec<u16>,
    pub closed: Vec<bool>,
}

impl LaneBatch {
    pub fn from_lanes(lanes: &[Lane]) -> Self {
        Self {
            bits: lanes.iter().map(|l| l.bits).collect(),
            len: lanes.iter().map(|l| l.len_bits).collect(),
            closed: lanes.iter().map(|l| l.closed).collect(),
        }
    }

    pub fn len(&self) -> usize {
        self.bits.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bits.is_empty()
    }
}

/// Scalar batch containment. `mask[i]` is true when `query` contains lane `i`.
/// Lanes longer than 64 bits are rejected by the caller; this kernel is the
/// 64-bit fast path, matching the SIMD kernels bit for bit.
pub fn batch_contains_fast(query: &Lane, batch: &LaneBatch) -> Vec<bool> {
    let mut mask = Vec::with_capacity(batch.len());
    for i in 0..batch.len() {
        mask.push(fast_contains(
            query,
            batch.bits[i],
            batch.len[i],
            batch.closed[i],
        ));
    }
    mask
}

pub fn fast_contains(query: &Lane, bits: u64, len: u16, _closed_candidate: bool) -> bool {
    if query.len_bits > 64 || len > 64 {
        return false;
    }
    if query.len_bits > len {
        return false;
    }
    if query.closed && query.len_bits != len {
        return false;
    }
    if query.len_bits == 0 {
        return true;
    }
    let mask = if query.len_bits == 64 {
        !0u64
    } else {
        !0u64 << (64 - query.len_bits)
    };
    (query.bits & mask) == (bits & mask)
}
