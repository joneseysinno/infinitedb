//! Length-prefixed lane encoding. Spill bytes are inline.
//!
//! `encode` writes each lane in canonical form, so equal lanes encode to
//! equal bytes. `decode` clears bits past a lane's length and drops extra
//! spill bytes (M4); a spill too short for the length is `BadSpill`.

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, vec, vec::Vec};

use crate::key::{Lane, VectorKey};

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CodecError {
    Truncated,
    BadSpill,
}

pub fn encode(key: &VectorKey) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(key.lanes.len() as u16).to_le_bytes());
    for lane in &key.lanes {
        let lane = &lane.canonical();
        out.extend_from_slice(&lane.bits.to_le_bytes());
        out.extend_from_slice(&lane.len_bits.to_le_bytes());
        out.push(u8::from(lane.closed));
        let spill = lane.spill.as_deref().unwrap_or(&[]);
        out.extend_from_slice(&(spill.len() as u16).to_le_bytes());
        out.extend_from_slice(spill);
    }
    out
}

pub fn decode(bytes: &[u8]) -> Result<VectorKey, CodecError> {
    if bytes.len() < 2 {
        return Err(CodecError::Truncated);
    }
    let n = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
    let mut at = 2;
    // Each lane is at least bits u64 + len u16 + closed u8 + spill length u16.
    if n.saturating_mul(13) > bytes.len() - at {
        return Err(CodecError::Truncated);
    }
    let mut lanes = Vec::with_capacity(n);
    for _ in 0..n {
        if at + 8 + 2 + 1 + 2 > bytes.len() {
            return Err(CodecError::Truncated);
        }
        let bits = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        at += 8;
        let len_bits = u16::from_le_bytes([bytes[at], bytes[at + 1]]);
        at += 2;
        let closed = bytes[at] != 0;
        at += 1;
        let spill_len = u16::from_le_bytes([bytes[at], bytes[at + 1]]) as usize;
        at += 2;
        if at + spill_len > bytes.len() {
            return Err(CodecError::Truncated);
        }
        let spill = if spill_len == 0 {
            None
        } else {
            Some(bytes[at..at + spill_len].to_vec().into_boxed_slice())
        };
        at += spill_len;
        let lane = Lane {
            bits,
            len_bits,
            closed,
            spill,
        };
        let needed = usize::from(lane.len_bits.saturating_sub(64)).div_ceil(8);
        if lane.spill.as_deref().map_or(0, <[u8]>::len) < needed {
            return Err(CodecError::BadSpill);
        }
        lanes.push(lane.canonical());
    }
    if at != bytes.len() {
        return Err(CodecError::Truncated);
    }
    Ok(VectorKey { lanes })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lane_count_the_bytes_cannot_hold_is_truncated() {
        assert_eq!(decode(&u16::MAX.to_le_bytes()), Err(CodecError::Truncated));
        let key = VectorKey::new(vec![Lane::from_bools(&[true, false, true], true)]);
        assert_eq!(decode(&encode(&key)), Ok(key));
    }
}
