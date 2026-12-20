//! Scalar kernels. Every SIMD kernel is checked against these.

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::{Lane, VectorKey};

/// `query` contains `candidate` when, on every lane, `query`'s bits are a
/// prefix of `candidate`'s and `query` is open or the two lanes are equal.
pub fn contains(query: &VectorKey, candidate: &VectorKey) -> bool {
    if query.lane_count() != candidate.lane_count() {
        return false;
    }
    query
        .lanes
        .iter()
        .zip(candidate.lanes.iter())
        .all(|(a, b)| lane_contains(a, b))
}

pub fn lane_contains(query: &Lane, candidate: &Lane) -> bool {
    if query.len_bits > candidate.len_bits {
        return false;
    }
    if query.closed && query.len_bits != candidate.len_bits {
        return false;
    }
    (0..query.len_bits).all(|i| query.bit(i) == candidate.bit(i))
}

/// A box is one inclusive span per lane, at a stated bit length, high-aligned
/// in the same way as [`Lane::bits`]. A span is at most 64 bits long; a
/// longer span is malformed and matches nothing.
///
/// A key lane may be longer than 64 bits (a spilled lane). Every span edge
/// falls on a 64-bit boundary, so a lane's first 64 bits decide whether it
/// meets the span, and the spill never changes the answer (M2).
#[derive(Clone, Debug)]
pub struct BoxQuery {
    pub lanes: Vec<LaneSpan>,
}

#[derive(Clone, Debug)]
pub struct LaneSpan {
    pub lo_bits: u64,
    pub hi_bits: u64,
    pub len_bits: u16,
}

/// The key's cell overlaps the box on every lane.
pub fn intersects_box(key: &VectorKey, query: &BoxQuery) -> bool {
    if key.lane_count() != query.lanes.len() {
        return false;
    }
    key.lanes
        .iter()
        .zip(query.lanes.iter())
        .all(|(lane, span)| lane_intersects(lane, span))
}

fn lane_intersects(lane: &Lane, span: &LaneSpan) -> bool {
    if span.len_bits > 64 || span.len_bits == 0 {
        return false;
    }
    let (start, end) = lane_range(lane);
    let (lo, hi) = span_range(span);
    start < hi && lo < end
}

/// Half-open range of a lane inside the unit interval scaled by 2^64.
fn lane_range(lane: &Lane) -> (u128, u128) {
    if lane.len_bits == 0 {
        return (0, 1u128 << 64);
    }
    let shift = 64 - u32::from(lane.len_bits.min(64));
    let prefix = (lane.bits as u128) >> shift;
    if lane.closed {
        let point = prefix << shift;
        (point, point.saturating_add(1))
    } else if shift == 0 {
        (prefix, prefix.saturating_add(1).min(1u128 << 64))
    } else {
        let start = prefix << shift;
        let end = (prefix + 1) << shift;
        (start, end)
    }
}

fn span_range(span: &LaneSpan) -> (u128, u128) {
    let shift = 64 - u32::from(span.len_bits);
    let lo = ((span.lo_bits as u128) >> shift) << shift;
    let hi_prefix = (span.hi_bits as u128) >> shift;
    let hi = (hi_prefix + 1) << shift;
    (lo, hi)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommonPrefix {
    pub lanes: Vec<Lane>,
    /// Minimum per-lane common-prefix length.
    pub min_len: u16,
}

pub fn common_prefix(left: &VectorKey, right: &VectorKey) -> Option<CommonPrefix> {
    if left.lane_count() != right.lane_count() {
        return None;
    }
    let mut lanes = Vec::with_capacity(left.lane_count());
    let mut min_len = u16::MAX;
    for (a, b) in left.lanes.iter().zip(right.lanes.iter()) {
        let n = (0..a.len_bits.min(b.len_bits))
            .take_while(|i| a.bit(*i) == b.bit(*i))
            .count() as u16;
        let mut lane = a.clone();
        lane.truncate(n);
        lane.closed = false;
        min_len = min_len.min(n);
        lanes.push(lane);
    }
    if min_len == u16::MAX {
        min_len = 0;
    }
    Some(CommonPrefix { lanes, min_len })
}

/// Two cells intersect when, on every lane, one lane is a prefix of the other.
/// The direction may differ from lane to lane: `(1111/4, ε)` and `(1/1, 1/1)`
/// intersect although neither key contains the other.
pub fn prefix_overlap(left: &VectorKey, right: &VectorKey) -> bool {
    left.lane_count() == right.lane_count()
        && left
            .lanes
            .iter()
            .zip(right.lanes.iter())
            .all(|(a, b)| lane_contains(a, b) || lane_contains(b, a))
}
