//! Skilling's Hilbert curve, as a serialization order for cell keys.
//!
//! Transplanted from 0.4.1 `infinitedb_index/hilbert.rs`. Nothing in the core
//! calls this. Unequal lane lengths are padded to the longest lane, at most
//! 32 bits, which is the compact-Hilbert path used for block ordering.

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::VectorKey;

pub fn rank(key: &VectorKey) -> u128 {
    if key.lanes.is_empty() {
        return 0;
    }
    let mut bits = key
        .lanes
        .iter()
        .map(|lane| lane.len_bits)
        .max()
        .unwrap_or(0)
        .min(32);
    if bits == 0 {
        return 0;
    }
    while key.lanes.len() as u32 * u32::from(bits) > 128 && bits > 1 {
        bits -= 1;
    }
    let coords: Vec<u32> = key
        .lanes
        .iter()
        .map(|lane| {
            let mut value = 0u32;
            for i in 0..bits {
                value <<= 1;
                if lane.bit(i) {
                    value |= 1;
                }
            }
            value
        })
        .collect();
    encode(&coords, u32::from(bits))
}

pub fn encode(coords: &[u32], bits_per_dim: u32) -> u128 {
    let n = coords.len();
    assert!(n > 0, "At least one dimension required");
    assert!(
        n as u32 * bits_per_dim <= 128,
        "dims * bits_per_dim must be ≤ 128"
    );
    let b = bits_per_dim;
    let mask = if b == 64 { !0u64 } else { (1u64 << b) - 1 };
    let mut x: Vec<u64> = coords.iter().map(|&c| (c as u64) & mask).collect();
    axes_to_transpose(&mut x, b, n);
    compact(&x, n, b)
}

pub fn decode(key: u128, dims: usize, bits_per_dim: u32) -> Vec<u32> {
    assert!(dims > 0);
    assert!(dims as u32 * bits_per_dim <= 128);
    let mut x = decompact(key, dims, bits_per_dim);
    transpose_to_axes(&mut x, bits_per_dim, dims);
    x.into_iter().map(|v| v as u32).collect()
}

fn axes_to_transpose(x: &mut [u64], b: u32, n: usize) {
    let m = 1u64 << (b - 1);
    let mut q = m;
    while q > 1 {
        let p = q - 1;
        for i in 0..n {
            if x[i] & q != 0 {
                x[0] ^= p;
            } else {
                let t = (x[0] ^ x[i]) & p;
                x[0] ^= t;
                x[i] ^= t;
            }
        }
        q >>= 1;
    }
    for i in 1..n {
        x[i] ^= x[i - 1];
    }
    let mut t = 0u64;
    let mut q2 = m;
    while q2 > 1 {
        if x[n - 1] & q2 != 0 {
            t ^= q2 - 1;
        }
        q2 >>= 1;
    }
    for xi in x.iter_mut() {
        *xi ^= t;
    }
}

fn transpose_to_axes(x: &mut [u64], b: u32, n: usize) {
    let t = x[n - 1] >> 1;
    for i in (1..n).rev() {
        x[i] ^= x[i - 1];
    }
    x[0] ^= t;
    let mut p = 2u64;
    let limit = 1u64 << b;
    while p != limit {
        let q = p - 1;
        for i in (0..n).rev() {
            if x[i] & p != 0 {
                x[0] ^= q;
            } else {
                let t2 = (x[0] ^ x[i]) & q;
                x[0] ^= t2;
                x[i] ^= t2;
            }
        }
        p <<= 1;
    }
}

fn compact(x: &[u64], n: usize, b: u32) -> u128 {
    let total = b as usize * n;
    let mut h: u128 = 0;
    for p in 0..total {
        let q = total - 1 - p;
        let axis = q % n;
        let bit_in_axis = b as usize - 1 - q / n;
        if x[axis] & (1u64 << bit_in_axis) != 0 {
            h |= 1u128 << p;
        }
    }
    h
}

fn decompact(key: u128, n: usize, b: u32) -> Vec<u64> {
    let total = b as usize * n;
    let mut x = vec![0u64; n];
    for p in 0..total {
        let q = total - 1 - p;
        let axis = q % n;
        let bit_in_axis = b as usize - 1 - q / n;
        if key & (1u128 << p) != 0 {
            x[axis] |= 1u64 << bit_in_axis;
        }
    }
    x
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_roundtrip_2d() {
        let pts = [
            vec![0u32, 0],
            vec![1, 0],
            vec![0, 1],
            vec![3, 3],
            vec![7, 5],
        ];
        for pt in &pts {
            let key = encode(pt, 4);
            assert_eq!(decode(key, 2, 4), *pt);
        }
    }

    #[test]
    fn encode_decode_roundtrip_3d() {
        let pt = vec![3u32, 1, 2];
        assert_eq!(decode(encode(&pt, 4), 3, 4), pt);
    }

    #[test]
    fn encode_decode_roundtrip_bits32() {
        let pt2 = vec![0xFFFF_FFFFu32, 0xFFFF_FFFF];
        assert_eq!(decode(encode(&pt2, 32), 2, 32), pt2);
        let pt4 = vec![1u32, 2, 3, 4];
        assert_eq!(decode(encode(&pt4, 32), 4, 32), pt4);
    }
}
