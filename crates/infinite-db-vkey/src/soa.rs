//! Struct-of-arrays batch layout: one array per lane field, across many keys.

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::Lane;

#[derive(Clone, Debug)]
pub struct LaneBatch {
    pub bits: Vec<u64>,
    pub len: Vec<u16>,
    pub closed: Vec<bool>,
    /// Each lane's spill, for queries longer than 64 bits.
    pub spill: Vec<Option<Box<[u8]>>>,
}

impl LaneBatch {
    pub fn from_lanes(lanes: &[Lane]) -> Self {
        Self {
            bits: lanes.iter().map(|l| l.bits).collect(),
            len: lanes.iter().map(|l| l.len_bits).collect(),
            closed: lanes.iter().map(|l| l.closed).collect(),
            spill: lanes.iter().map(|l| l.spill.clone()).collect(),
        }
    }

    /// Lane `index` rebuilt whole.
    pub fn lane(&self, index: usize) -> Lane {
        Lane {
            bits: self.bits[index],
            len_bits: self.len[index],
            closed: self.closed[index],
            spill: self.spill[index].clone(),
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
/// Matches the SIMD kernels bit for bit, and [`crate::scalar::lane_contains`]
/// for every lane length: a query up to 64 bits long is decided by the
/// first 64 bits of each candidate, and a longer query compares spills (M2).
pub fn batch_contains_fast(query: &Lane, batch: &LaneBatch) -> Vec<bool> {
    if query.len_bits > 64 {
        return batch_contains_long(query, batch);
    }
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

/// Containment for a query up to 64 bits long. The candidate may be any
/// length: only its first `query.len_bits` bits matter. A longer query
/// needs the candidate's spill; use [`batch_contains_fast`] for it.
pub fn fast_contains(query: &Lane, bits: u64, len: u16, _closed_candidate: bool) -> bool {
    if query.len_bits > 64 {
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

/// Containment for a query longer than 64 bits, lane by lane.
pub fn batch_contains_long(query: &Lane, batch: &LaneBatch) -> Vec<bool> {
    (0..batch.len())
        .map(|index| crate::scalar::lane_contains(query, &batch.lane(index)))
        .collect()
}
