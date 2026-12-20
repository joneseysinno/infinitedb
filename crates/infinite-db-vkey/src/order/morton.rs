//! Morton order by bit interleave. BMI2 bit-deposit when the CPU has it.

use crate::key::VectorKey;

pub fn rank(key: &VectorKey) -> u128 {
    if key.lanes.is_empty() {
        return 0;
    }
    let bits = key
        .lanes
        .iter()
        .map(|lane| lane.len_bits)
        .max()
        .unwrap_or(0)
        .min(32) as usize;
    let dims = key.lanes.len().min(4);
    let mut out = 0u128;
    for bit in 0..bits {
        for (dim, lane) in key.lanes.iter().take(dims).enumerate() {
            if lane.bit(bit as u16) {
                let pos = bit * dims + dim;
                if pos < 128 {
                    out |= 1u128 << pos;
                }
            }
        }
    }
    out
}

/// Deposit `src` bits into the positions set in `mask`. Scalar stand-in for
/// `_pdep_u64`, and the BMI2 path when it is available.
pub fn bit_deposit(src: u64, mask: u64) -> u64 {
    #[cfg(all(feature = "std", target_arch = "x86_64"))]
    {
        if std::is_x86_feature_detected!("bmi2") {
            return unsafe { core::arch::x86_64::_pdep_u64(src, mask) };
        }
    }
    deposit_scalar(src, mask)
}

pub fn deposit_scalar(mut src: u64, mut mask: u64) -> u64 {
    let mut result = 0u64;
    while mask != 0 {
        let bit = mask & mask.wrapping_neg();
        if src & 1 == 1 {
            result |= bit;
        }
        src >>= 1;
        mask ^= bit;
    }
    result
}
