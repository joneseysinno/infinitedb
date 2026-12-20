//! A snapshot is a revision ceiling plus the scopes it admits.
//!
//! The block list is not part of the snapshot. It is a cache that compaction
//! is free to rebuild.

use std::collections::BTreeSet;

use crate::ids::SpaceId;
use crate::session::VersionVector;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub id: u64,
    pub vector: VersionVector,
    pub scopes: BTreeSet<SpaceId>,
}

impl Snapshot {
    pub fn admits(&self, scope: SpaceId) -> bool {
        self.scopes.contains(&scope)
    }
}

pub fn encode_snapshot(snapshot: &Snapshot) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&snapshot.id.to_le_bytes());
    snapshot.vector.encode_into(&mut out);
    out.extend_from_slice(&(snapshot.scopes.len() as u32).to_le_bytes());
    for scope in &snapshot.scopes {
        out.extend_from_slice(&scope.0.to_le_bytes());
    }
    out
}

pub fn decode_snapshot(bytes: &[u8]) -> Option<Snapshot> {
    let mut at = 0;
    let id = u64::from_le_bytes(take(bytes, &mut at, 8)?.try_into().ok()?);
    let vector = VersionVector::decode_from(bytes, &mut at).ok()?;
    let scope_count = u32::from_le_bytes(take(bytes, &mut at, 4)?.try_into().ok()?) as usize;
    let mut scopes = BTreeSet::new();
    for _ in 0..scope_count {
        scopes.insert(SpaceId(u64::from_le_bytes(
            take(bytes, &mut at, 8)?.try_into().ok()?,
        )));
    }
    if at != bytes.len() {
        return None;
    }
    Some(Snapshot { id, vector, scopes })
}

fn take<'a>(bytes: &'a [u8], at: &mut usize, len: usize) -> Option<&'a [u8]> {
    let end = at.checked_add(len)?;
    if end > bytes.len() {
        return None;
    }
    let slice = &bytes[*at..end];
    *at = end;
    Some(slice)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_roundtrip() {
        let mut vector = VersionVector::default();
        vector.insert(crate::hlc::SessionId(1), crate::ids::RevisionId::legacy(4));
        let snapshot = Snapshot {
            id: 3,
            vector,
            scopes: BTreeSet::from([SpaceId(1), SpaceId(9)]),
        };
        assert_eq!(decode_snapshot(&encode_snapshot(&snapshot)), Some(snapshot));
    }
}
