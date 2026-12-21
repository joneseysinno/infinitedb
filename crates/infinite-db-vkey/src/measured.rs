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

/// Why a value has no measured key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MeasuredError {
    /// The value, or the mapped fraction, is NaN. NaN has no place in the
    /// order, so it gets no cell instead of landing in the first one (M5).
    NotANumber,
    /// `min` or `max` is not finite, or `max < min`.
    BadAxis,
}

impl core::fmt::Display for MeasuredError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            MeasuredError::NotANumber => f.write_str("measured value is NaN"),
            MeasuredError::BadAxis => {
                f.write_str("measured axis bounds are not finite and ordered")
            }
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for MeasuredError {}

/// The dyadic key of `value` on `axis`. Values outside `[min, max)`,
/// including ±infinity, clamp to the first or last cell. NaN is an error.
pub fn encode_measured(value: f64, axis: MeasuredAxis) -> Result<Lane, MeasuredError> {
    encode_measured_mapped(value, axis, |v| v)
}

/// `map` is applied to the clamped fraction before the dyadic expansion.
/// It must be order-preserving if the caller wants order preservation.
pub fn encode_measured_mapped(
    value: f64,
    axis: MeasuredAxis,
    map: impl Fn(f64) -> f64,
) -> Result<Lane, MeasuredError> {
    if value.is_nan() {
        return Err(MeasuredError::NotANumber);
    }
    if !axis.min.is_finite() || !axis.max.is_finite() || axis.max < axis.min {
        return Err(MeasuredError::BadAxis);
    }
    let width = axis.max - axis.min;
    let raw = if width == 0.0 {
        0.0
    } else {
        (value - axis.min) / width
    };
    let clamped = raw.clamp(0.0, 1.0 - f64::EPSILON);
    let mapped = map(clamped);
    if mapped.is_nan() {
        return Err(MeasuredError::NotANumber);
    }
    let mut fraction = mapped.clamp(0.0, 1.0 - f64::EPSILON);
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
    Ok(Lane::from_bools(&bits, true))
}
