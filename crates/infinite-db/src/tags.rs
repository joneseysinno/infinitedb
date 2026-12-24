//! Canonical varint tag maps (D-SC9).
//!
//! A tag set is a sorted map of `(TagId: u32, value: u64)`. The encoding is a
//! LEB128 count, then delta-encoded keys and values, each as LEB128. Insertion
//! order does not change the bytes.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Tag identifier. Storage reserves none of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TagId(pub u32);

/// Sorted tag map. Equality and encoding follow key order, not insertion order.
///
/// One word wide, and a clone shares the tags: a claim and the index row of
/// its revision hold the same ones (D-050-83).
#[derive(Clone, Default)]
pub struct TagSet {
    /// `None` when there are none.
    entries: Option<Arc<Entries>>,
}

/// A tree node costs about 200 bytes for its first tag, and most claims have
/// one to four. An insert into a sorted vec moves what follows, so a set with
/// many tags is a tree.
#[derive(Clone)]
enum Entries {
    Few(Vec<(TagId, u64)>),
    Many(BTreeMap<TagId, u64>),
}

const FEW: usize = 32;

impl fmt::Debug for TagSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl PartialEq for TagSet {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl Eq for TagSet {}

impl TagSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, id: TagId, value: u64) {
        self.replace(id, value);
    }

    /// [`Self::insert`], returning the value it replaces.
    fn replace(&mut self, id: TagId, value: u64) -> Option<u64> {
        let Some(entries) = &mut self.entries else {
            self.entries = Some(Arc::new(Entries::Few(vec![(id, value)])));
            return None;
        };
        let entries = Arc::make_mut(entries);
        match entries {
            Entries::Many(map) => map.insert(id, value),
            Entries::Few(pairs) => match pairs.binary_search_by_key(&id, |pair| pair.0) {
                Ok(at) => Some(std::mem::replace(&mut pairs[at].1, value)),
                Err(at) if pairs.len() < FEW => {
                    pairs.reserve_exact(1);
                    pairs.insert(at, (id, value));
                    None
                }
                Err(_) => {
                    let mut map: BTreeMap<TagId, u64> = pairs.drain(..).collect();
                    map.insert(id, value);
                    *entries = Entries::Many(map);
                    None
                }
            },
        }
    }

    pub fn get(&self, id: TagId) -> Option<u64> {
        match self.entries.as_deref()? {
            Entries::Few(pairs) => {
                let at = pairs.binary_search_by_key(&id, |pair| pair.0).ok()?;
                Some(pairs[at].1)
            }
            Entries::Many(map) => map.get(&id).copied(),
        }
    }

    pub fn len(&self) -> usize {
        match self.entries.as_deref() {
            None => 0,
            Some(Entries::Few(pairs)) => pairs.len(),
            Some(Entries::Many(map)) => map.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_none()
    }

    /// In key order.
    pub fn iter(&self) -> impl Iterator<Item = (TagId, u64)> + '_ {
        let (few, many) = match self.entries.as_deref() {
            None => (None, None),
            Some(Entries::Few(pairs)) => (Some(pairs), None),
            Some(Entries::Many(map)) => (None, Some(map)),
        };
        let few = few.into_iter().flatten().copied();
        few.chain(many.into_iter().flatten().map(|(id, value)| (*id, *value)))
    }

    /// One byte sequence per set.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        write_leb128(&mut out, self.len() as u64);
        let mut prev: u32 = 0;
        let mut first = true;
        for (id, value) in self.iter() {
            let delta = if first {
                first = false;
                id.0
            } else {
                id.0 - prev
            };
            prev = id.0;
            write_leb128(&mut out, delta as u64);
            write_leb128(&mut out, value);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<(Self, usize), TagError> {
        let (count, mut at) = read_leb128(bytes, 0)?;
        let mut tags = Self::new();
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
            if tags.replace(TagId(key), value).is_some() {
                return Err(TagError::DuplicateKey);
            }
        }
        Ok((tags, at))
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
    fn few_and_many_tags_read_the_same() {
        let mut tags = TagSet::new();
        assert!(tags.is_empty() && tags.get(TagId(1)).is_none());
        // Out of order, past where the set becomes a tree, each twice.
        for step in 0..200u32 {
            let id = step * 7 % 100;
            tags.insert(TagId(id), u64::from(step));
            let shared = tags.clone();
            tags.insert(TagId(id), u64::from(id) * 3);
            assert_eq!(shared.get(TagId(id)), Some(u64::from(step)));
        }
        let pairs: Vec<_> = tags.iter().collect();
        let wanted: Vec<_> = (0..100).map(|id| (TagId(id), u64::from(id) * 3)).collect();
        assert_eq!(pairs, wanted);
        assert_eq!((tags.len(), tags.get(TagId(100))), (100, None));
        assert_eq!(TagSet::decode(&tags.encode()).unwrap().0, tags);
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
