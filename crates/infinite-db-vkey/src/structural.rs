//! Structural codes. A child's code is its ordinal at a fixed width.
//! Appending another child does not change a sibling's code.

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::Lane;

pub fn ordinal_code(ordinal: u32, width_bits: u16) -> Lane {
    let width = width_bits.min(32) as usize;
    let mut bits = Vec::with_capacity(width);
    for i in (0..width).rev() {
        bits.push(((ordinal >> i) & 1) == 1);
    }
    Lane::from_bools(&bits, true)
}

/// Join `segments` into one lane; it is closed if the last segment is.
///
/// Builds the bits once rather than pushing them one at a time, which
/// reallocated the spill every eighth bit (audit L5).
///
/// # Panics
///
/// If the segments hold more than [`Lane::MAX_BITS`] bits together.
pub fn concat(segments: &[Lane]) -> Lane {
    let total: usize = segments
        .iter()
        .map(|segment| segment.len_bits as usize)
        .sum();
    let mut bits = Vec::with_capacity(total);
    let mut closed = true;
    for segment in segments {
        bits.extend((0..segment.len_bits).map(|i| segment.bit(i)));
        closed = segment.closed;
    }
    Lane::from_bools(&bits, closed)
}
