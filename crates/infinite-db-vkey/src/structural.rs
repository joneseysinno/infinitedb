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

pub fn concat(segments: &[Lane]) -> Lane {
    let mut out = Lane::empty(true);
    for segment in segments {
        for i in 0..segment.len_bits {
            out.push_bit(segment.bit(i));
        }
        out.closed = segment.closed;
    }
    out
}
