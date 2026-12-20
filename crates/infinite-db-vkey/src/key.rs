//! A vector key is one lane per axis. Bit 0 of a lane is the high bit of `bits`.

use alloc::boxed::Box;
use alloc::vec::Vec;

/// One axis prefix.
///
/// Equality, hashing, and the codec look only at the `len_bits` bits the
/// lane holds (M4). Bits of `bits` past `len_bits`, spill bits past the
/// length, and spill bytes beyond the ones the length needs are ignored, so
/// two lanes that hold the same prefix are equal however they were built.
#[derive(Clone, Debug)]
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
            let mut bytes = self.spill.take().map(|b| b.into_vec()).unwrap_or_default();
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

impl Lane {
    /// The first 64 bits with everything past `len_bits` cleared.
    pub fn masked_bits(&self) -> u64 {
        match self.len_bits {
            0 => 0,
            len if len >= 64 => self.bits,
            len => self.bits & (!0u64 << (64 - len)),
        }
    }

    /// Spill bytes the length needs, with bits past `len_bits` cleared in
    /// the last one. Missing bytes read as zero.
    fn spill_byte(&self, index: usize) -> u8 {
        let spill_bits = usize::from(self.len_bits.saturating_sub(64));
        let needed = spill_bits.div_ceil(8);
        if index >= needed {
            return 0;
        }
        let byte = self
            .spill
            .as_deref()
            .and_then(|spill| spill.get(index))
            .copied()
            .unwrap_or(0);
        let leftover = spill_bits % 8;
        if index + 1 == needed && leftover != 0 {
            byte & (!0u8 << (8 - leftover))
        } else {
            byte
        }
    }

    fn spill_len(&self) -> usize {
        usize::from(self.len_bits.saturating_sub(64)).div_ceil(8)
    }

    /// Whether every stored bit past `len_bits` is zero and the spill holds
    /// exactly the bytes the length needs.
    pub fn is_canonical(&self) -> bool {
        if self.bits != self.masked_bits() {
            return false;
        }
        let needed = self.spill_len();
        match self.spill.as_deref() {
            None => needed == 0,
            Some(spill) => {
                spill.len() == needed && (0..needed).all(|i| spill[i] == self.spill_byte(i))
            }
        }
    }

    /// The same prefix with junk bits cleared and the spill trimmed.
    pub fn canonical(&self) -> Self {
        let needed = self.spill_len();
        Self {
            bits: self.masked_bits(),
            len_bits: self.len_bits,
            closed: self.closed,
            spill: (needed > 0).then(|| {
                (0..needed)
                    .map(|i| self.spill_byte(i))
                    .collect::<Vec<u8>>()
                    .into_boxed_slice()
            }),
        }
    }
}

impl PartialEq for Lane {
    fn eq(&self, other: &Self) -> bool {
        self.len_bits == other.len_bits
            && self.closed == other.closed
            && self.masked_bits() == other.masked_bits()
            && (0..self.spill_len()).all(|i| self.spill_byte(i) == other.spill_byte(i))
    }
}

impl Eq for Lane {}

impl core::hash::Hash for Lane {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.len_bits.hash(state);
        self.closed.hash(state);
        self.masked_bits().hash(state);
        for i in 0..self.spill_len() {
            self.spill_byte(i).hash(state);
        }
    }
}

/// One lane per axis. Lanes in one key are the axes of one chart.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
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
