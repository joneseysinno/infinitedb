//! Canonical varint tag maps (D-SC9).
//!
//! A tag set is a sorted map of `(TagId: u32, value: u64)`. The encoding is a
//! LEB128 count, then delta-encoded keys and values, each as LEB128. Insertion
//! order does not change the bytes.

use std::collections::BTreeMap;

/// Tag identifier. Storage reserves none of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TagId(pub u32);

/// Sorted tag map. Equality and encoding follow key order, not insertion order.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TagSet {
    entries: BTreeMap<TagId, u64>,
}

impl TagSet {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, id: TagId, value: u64) {
        self.entries.insert(id, value);
    }

    pub fn get(&self, id: TagId) -> Option<u64> {
        self.entries.get(&id).copied()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (TagId, u64)> + '_ {
        self.entries.iter().map(|(k, v)| (*k, *v))
    }

    /// One byte sequence per set.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        write_leb128(&mut out, self.entries.len() as u64);
        let mut prev: u32 = 0;
        let mut first = true;
        for (id, value) in &self.entries {
            let delta = if first {
                first = false;
                id.0
            } else {
                id.0 - prev
            };
            prev = id.0;
            write_leb128(&mut out, delta as u64);
            write_leb128(&mut out, *value);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<(Self, usize), TagError> {
        let (count, mut at) = read_leb128(bytes, 0)?;
        let mut entries = BTreeMap::new();
        let mut prev: u32 = 0;
        for i in 0..count {
            let (delta, next) = read_leb128(bytes, at)?;
            at = next;
            let (value, next) = read_leb128(bytes, at)?;
            at = next;
            if delta > u64::from(u32::MAX) {
                return Err(TagError::Overflow);
            }
            let key = if i == 0 {
                delta as u32
            } else {
                prev.checked_add(delta as u32).ok_or(TagError::Overflow)?
            };
            prev = key;
            if entries.insert(TagId(key), value).is_some() {
                return Err(TagError::DuplicateKey);
            }
        }
        Ok((Self { entries }, at))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TagError {
    Truncated,
    Overflow,
    DuplicateKey,
}

fn write_leb128(out: &mut Vec<u8>, mut n: u64) {
    loop {
        let mut byte = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            break;
        }
    }
}

fn read_leb128(bytes: &[u8], mut at: usize) -> Result<(u64, usize), TagError> {
    let mut n = 0u64;
    let mut shift = 0;
    loop {
        if at >= bytes.len() {
            return Err(TagError::Truncated);
        }
        let byte = bytes[at];
        at += 1;
        if shift == 63 && byte > 1 {
            return Err(TagError::Overflow);
        }
        n |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((n, at));
        }
        shift += 7;
        if shift > 63 {
            return Err(TagError::Overflow);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_canonical_order() {
        let mut left = TagSet::new();
        left.insert(TagId(3), 9);
        left.insert(TagId(1), 4);
        left.insert(TagId(2), 7);
        let mut right = TagSet::new();
        right.insert(TagId(1), 4);
        right.insert(TagId(2), 7);
        right.insert(TagId(3), 9);
        assert_eq!(left.encode(), right.encode());
        let (decoded, used) = TagSet::decode(&left.encode()).unwrap();
        assert_eq!(used, left.encode().len());
        assert_eq!(decoded, left);
    }

    #[test]
    fn three_small_tags_fit_in_seven_bytes() {
        let mut tags = TagSet::new();
        tags.insert(TagId(1), 1);
        tags.insert(TagId(2), 1);
        tags.insert(TagId(3), 1);
        let bytes = tags.encode();
        assert!(
            bytes.len() <= 7,
            "encoded {} bytes: {bytes:02x?}",
            bytes.len()
        );
    }
}
