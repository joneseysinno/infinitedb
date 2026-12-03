//! Dyadic measured axes. A key is a pure function of the value and the axis.
//! Refining `max_bits` appends bits and does not change the ones already written.

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::Lane;

#[derive(Clone, Copy, Debug)]
pub struct MeasuredAxis {
    pub min: f64,
    pub max: f64,
    pub max_bits: u16,
}

pub fn encode_measured(value: f64, axis: MeasuredAxis) -> Lane {
    encode_measured_mapped(value, axis, |v| v)
}

/// `map` is applied to the clamped fraction before the dyadic expansion.
/// It must be order-preserving if the caller wants order preservation.
pub fn encode_measured_mapped(value: f64, axis: MeasuredAxis, map: impl Fn(f64) -> f64) -> Lane {
    let width = axis.max - axis.min;
    let raw = if width == 0.0 {
        0.0
    } else {
        (value - axis.min) / width
    };
    let clamped = raw.clamp(0.0, 1.0 - f64::EPSILON);
    let mut fraction = map(clamped).clamp(0.0, 1.0 - f64::EPSILON);
    let mut bits = Vec::with_capacity(axis.max_bits as usize);
    for _ in 0..axis.max_bits {
        fraction *= 2.0;
        if fraction >= 1.0 {
            bits.push(true);
            fraction -= 1.0;
        } else {
            bits.push(false);
        }
    }
    Lane::from_bools(&bits, true)
}
