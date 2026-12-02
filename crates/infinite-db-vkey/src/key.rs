//! A vector key is one lane per axis. Bit 0 of a lane is the high bit of `bits`.

use alloc::boxed::Box;
use alloc::vec::Vec;

/// One axis prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lane {
    /// First 64 bits, bit 0 in the high position. Unused low bits are zero.
    pub bits: u64,
    pub len_bits: u16,
    /// Closed names this exact prefix. Open names every extension of it.
    pub closed: bool,
    pub spill: Option<Box<[u8]>>,
}

impl Lane {
    pub fn empty(closed: bool) -> Self {
        Self {
            bits: 0,
            len_bits: 0,
            closed,
            spill: None,
        }
    }

    /// Build a lane from MSB-first bits.
    pub fn from_bools(bits: &[bool], closed: bool) -> Self {
        let mut lane = Self::empty(closed);
        lane.len_bits = bits.len() as u16;
        let fast = bits.len().min(64);
        for (i, bit) in bits.iter().take(fast).enumerate() {
            if *bit {
                lane.bits |= 1u64 << (63 - i);
            }
        }
        if bits.len() > 64 {
            let rest = &bits[64..];
            let mut bytes = alloc::vec![0u8; rest.len().div_ceil(8)];
            for (i, bit) in rest.iter().enumerate() {
                if *bit {
                    bytes[i / 8] |= 1 << (7 - (i % 8));
                }
            }
            lane.spill = Some(bytes.into_boxed_slice());
        }
        lane
    }

    pub fn bit(&self, index: u16) -> bool {
        if index >= self.len_bits {
            return false;
        }
        if index < 64 {
            ((self.bits >> (63 - index)) & 1) == 1
        } else {
            let spill_index = (index - 64) as usize;
            let spill = self.spill.as_deref().unwrap_or(&[]);
            let byte = spill.get(spill_index / 8).copied().unwrap_or(0);
            ((byte >> (7 - (spill_index % 8))) & 1) == 1
        }
    }

    pub fn push_bit(&mut self, bit: bool) {
        let index = self.len_bits;
        self.len_bits = self.len_bits.saturating_add(1);
        if index < 64 {
            if bit {
                self.bits |= 1u64 << (63 - index);
            }
        } else {
            let spill_index = (index - 64) as usize;
            let byte_i = spill_index / 8;
            let mut bytes = self
                .spill
                .take()
                .map(|b| b.into_vec())
                .unwrap_or_default();
            if bytes.len() <= byte_i {
                bytes.resize(byte_i + 1, 0);
            }
            if bit {
                bytes[byte_i] |= 1 << (7 - (spill_index % 8));
            }
            self.spill = Some(bytes.into_boxed_slice());
        }
    }

    pub fn truncate(&mut self, len_bits: u16) {
        if len_bits >= self.len_bits {
            return;
        }
        self.len_bits = len_bits;
        if len_bits == 0 {
            self.bits = 0;
            self.spill = None;
            return;
        }
        if len_bits <= 64 {
            let keep = if len_bits == 64 {
                !0u64
            } else {
                !0u64 << (64 - len_bits)
            };
            self.bits &= keep;
            self.spill = None;
        } else {
            let spill_bits = (len_bits - 64) as usize;
            let bytes = spill_bits.div_ceil(8);
            if let Some(spill) = self.spill.as_mut() {
                let mut owned = spill.to_vec();
                owned.truncate(bytes);
                let leftover = spill_bits % 8;
                if leftover != 0 {
                    if let Some(last) = owned.last_mut() {
                        let mask = !0u8 << (8 - leftover);
                        *last &= mask;
                    }
                }
                *spill = owned.into_boxed_slice();
            }
        }
    }
}

/// One lane per axis. Lanes in one key are the axes of one chart.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorKey {
    pub lanes: Vec<Lane>,
}

impl VectorKey {
    pub fn new(lanes: Vec<Lane>) -> Self {
        Self { lanes }
    }

    pub fn lane_count(&self) -> usize {
        self.lanes.len()
    }
}
