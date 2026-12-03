//! Reader-side helper. Storage does not call this. A reader keeps its own cursor,
//! bootstraps from a sealed cut, and merges the tail it has not consumed yet.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;

use crate::claim::Claim;
use crate::feed::{FeedError, FeedStream};
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::kind::{Directionality, Polarity};
use crate::sealed_cut::SealedCut;
use crate::session::VersionVector;
use crate::write::Database;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowVector {
    pub edge: NodeId,
    pub delta: Vec<i32>,
    pub quantized: Vec<u32>,
}

pub const DEFAULT_BITS_PER_AXIS: u32 = 3;

pub fn quantize_axis(delta: i32, bits_per_axis: u32) -> u32 {
    let max_level = (1u32 << bits_per_axis).saturating_sub(1);
    if delta == 0 {
        return 0;
    }
    let sign = if delta > 0 { 1u32 } else { 0u32 };
    let mag = delta.unsigned_abs().min(max_level);
    1 + sign * (max_level + 1) + mag
}

pub fn quantize_direction(delta: &[i32], bits_per_axis: u32) -> Vec<u32> {
    delta
        .iter()
        .map(|&component| quantize_axis(component, bits_per_axis))
        .collect()
}
pub fn flow_vector(claim: &Claim) -> Option<FlowVector> {
    if claim.directionality() != Directionality::Directed || claim.tombstone() {
        return None;
    }
    let tail = claim
        .endpoints()
        .iter()
        .find(|endpoint| endpoint.polarity() == Polarity::Tail)?;
    let head = claim
        .endpoints()
        .iter()
        .find(|endpoint| endpoint.polarity() == Polarity::Head)?;
    let delta = (head.node().raw() as i32).wrapping_sub(tail.node().raw() as i32);
    let quantized = vec![quantize_axis(delta, DEFAULT_BITS_PER_AXIS)];
    Some(FlowVector {
        edge: claim.id(),
        delta: vec![delta],
        quantized,
    })
}

pub fn flows_at(claims: &[Claim]) -> Vec<FlowVector> {
    let mut out: Vec<FlowVector> = claims.iter().filter_map(flow_vector).collect();
    out.sort_by_key(|flow| flow.edge);
    out
}

#[derive(Debug, Clone)]
pub struct FeedConsumer {
    cursor: VersionVector,
}

impl FeedConsumer {
    pub fn new(cursor: VersionVector) -> Self {
        Self { cursor }
    }

    pub fn cursor(&self) -> &VersionVector {
        &self.cursor
    }

    pub fn bootstrap(
        &self,
        db: &Database,
        cut: &SealedCut,
    ) -> Result<(Vec<Claim>, FeedStream), FeedError> {
        db.bootstrap(cut)
    }

    pub fn save_cursor(&self, path: &Path) -> io::Result<()> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(self.cursor.0.len() as u32).to_le_bytes());
        for (session, revision) in &self.cursor.0 {
            bytes.extend_from_slice(&session.0.to_le_bytes());
            bytes.extend_from_slice(&revision.stamp().pack().to_le_bytes());
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, bytes)
    }

    pub fn load_cursor(path: &Path) -> io::Result<Self> {
        let bytes = fs::read(path)?;
        if bytes.len() < 4 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "short cursor"));
        }
        let count = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
        let mut at = 4;
        let mut cursor = VersionVector::default();
        for _ in 0..count {
            if bytes.len() < at + 4 + 16 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "short cursor"));
            }
            let session = SessionId(u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()));
            at += 4;
            let packed = u128::from_le_bytes(bytes[at..at + 16].try_into().unwrap());
            at += 16;
            cursor.0.insert(
                session,
                RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(packed)),
            );
        }
        Ok(Self { cursor })
    }

    /// Latest revision of each id, base first, then the unconsumed tail.
    pub fn merge_delta(base: &[Claim], delta: &[Claim]) -> Vec<Claim> {
        let mut latest: BTreeMap<NodeId, Claim> = BTreeMap::new();
        for claim in base.iter().chain(delta.iter()) {
            latest
                .entry(claim.id())
                .and_modify(|current| {
                    if claim.revision() > current.revision() {
                        *current = claim.clone();
                    }
                })
                .or_insert_with(|| claim.clone());
        }
        let mut out: Vec<Claim> = latest
            .into_values()
            .filter(|claim| !claim.tombstone())
            .collect();
        out.sort_by_key(|claim| claim.id());
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_directions_stay_in_distinct_buckets() {
        let up = quantize_direction(&[0, 10], DEFAULT_BITS_PER_AXIS);
        let down = quantize_direction(&[0, -10], DEFAULT_BITS_PER_AXIS);
        let flat = quantize_direction(&[5, 0], DEFAULT_BITS_PER_AXIS);
        assert_ne!(up, down);
        assert_ne!(up, flat);
        assert_ne!(down, flat);
    }
}
