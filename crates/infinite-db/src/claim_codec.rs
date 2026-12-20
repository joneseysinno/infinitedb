//! Deterministic claim codec. The first byte is the codec version.

use crate::claim::{Claim, Endpoint};
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Directionality, Kind, Polarity, Role};
use crate::provenance::{AuthoringFrameProvenance, FrameId, Provenance};
use crate::tags::TagSet;

pub const CLAIM_CODEC_VERSION: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimCodecError {
    UnknownVersion(u8),
    Truncated,
    BadUtf8,
    BadPolarity(u8),
    BadDirectionality(u8),
    BadTags,
    TrailingBytes,
}

impl std::fmt::Display for ClaimCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClaimCodecError::UnknownVersion(v) => write!(f, "unknown claim codec version {v}"),
            ClaimCodecError::Truncated => f.write_str("truncated claim"),
            ClaimCodecError::BadUtf8 => f.write_str("claim text is not utf-8"),
            ClaimCodecError::BadPolarity(v) => write!(f, "bad polarity {v}"),
            ClaimCodecError::BadDirectionality(v) => write!(f, "bad directionality {v}"),
            ClaimCodecError::BadTags => f.write_str("bad tag set"),
            ClaimCodecError::TrailingBytes => f.write_str("trailing bytes after claim"),
        }
    }
}

impl std::error::Error for ClaimCodecError {}

pub fn encode_claim(claim: &Claim) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(CLAIM_CODEC_VERSION);
    out.extend_from_slice(&claim.id().raw().to_le_bytes());
    out.extend_from_slice(&claim.revision().stamp().pack().to_le_bytes());
    out.extend_from_slice(&claim.session().0.to_le_bytes());
    out.extend_from_slice(&claim.scope().0.to_le_bytes());
    write_str(&mut out, claim.kind().as_str());
    out.push(match claim.directionality() {
        Directionality::Undirected => 0,
        Directionality::Directed => 1,
    });
    write_u32(&mut out, claim.endpoints().len() as u32);
    for endpoint in claim.endpoints() {
        write_str(&mut out, endpoint.role().as_str());
        out.extend_from_slice(&endpoint.node().raw().to_le_bytes());
        out.push(match endpoint.polarity() {
            Polarity::Tail => 0,
            Polarity::Head => 1,
            Polarity::Neutral => 2,
        });
        let tags = endpoint.tags().encode();
        write_u32(&mut out, tags.len() as u32);
        out.extend_from_slice(&tags);
    }
    let tags = claim.tags().encode();
    write_u32(&mut out, tags.len() as u32);
    out.extend_from_slice(&tags);
    write_u32(&mut out, claim.payload().len() as u32);
    out.extend_from_slice(claim.payload());
    encode_provenance(&mut out, claim.provenance());
    match claim.valid_to() {
        None => out.push(0),
        Some(rev) => {
            out.push(1);
            out.extend_from_slice(&rev.stamp().pack().to_le_bytes());
        }
    }
    out.push(u8::from(claim.tombstone()));
    out
}

pub fn decode_claim(bytes: &[u8]) -> Result<Claim, ClaimCodecError> {
    if bytes.is_empty() {
        return Err(ClaimCodecError::Truncated);
    }
    if bytes[0] != CLAIM_CODEC_VERSION {
        return Err(ClaimCodecError::UnknownVersion(bytes[0]));
    }
    let mut cur = Cursor { bytes, at: 1 };
    let id = NodeId::from_raw(cur.u128()?);
    let revision = RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(cur.u128()?));
    let session = SessionId(cur.u32()?);
    let scope = SpaceId(cur.u64()?);
    let kind = Kind::new(cur.str()?);
    let directionality = match cur.u8()? {
        0 => Directionality::Undirected,
        1 => Directionality::Directed,
        other => return Err(ClaimCodecError::BadDirectionality(other)),
    };
    // role length u32 + node u128 + polarity u8 + tag length u32.
    let endpoint_count = cur.count(25)?;
    let mut endpoints = Vec::with_capacity(endpoint_count);
    for _ in 0..endpoint_count {
        let role = Role::new(cur.str()?);
        let node = NodeId::from_raw(cur.u128()?);
        let polarity = match cur.u8()? {
            0 => Polarity::Tail,
            1 => Polarity::Head,
            2 => Polarity::Neutral,
            other => return Err(ClaimCodecError::BadPolarity(other)),
        };
        let tag_len = cur.u32()? as usize;
        let tag_bytes = cur.bytes(tag_len)?;
        let (tags, used) = TagSet::decode(tag_bytes).map_err(|_| ClaimCodecError::BadTags)?;
        if used != tag_bytes.len() {
            return Err(ClaimCodecError::BadTags);
        }
        endpoints.push(
            Endpoint::new(role, node)
                .with_polarity(polarity)
                .with_tags(tags),
        );
    }
    let tag_len = cur.u32()? as usize;
    let tag_bytes = cur.bytes(tag_len)?;
    let (tags, used) = TagSet::decode(tag_bytes).map_err(|_| ClaimCodecError::BadTags)?;
    if used != tag_bytes.len() {
        return Err(ClaimCodecError::BadTags);
    }
    let payload_len = cur.u32()? as usize;
    let payload = cur.bytes(payload_len)?.to_vec();
    let provenance = decode_provenance(&mut cur)?;
    let valid_to = match cur.u8()? {
        0 => None,
        1 => Some(RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(
            cur.u128()?,
        ))),
        _ => return Err(ClaimCodecError::Truncated),
    };
    let tombstone = cur.u8()? != 0;
    if cur.at != cur.bytes.len() {
        return Err(ClaimCodecError::TrailingBytes);
    }
    Ok(Claim::new(id, revision, scope, kind)
        .with_session(session)
        .with_directionality(directionality)
        .with_endpoints(endpoints)
        .with_tags(tags)
        .with_payload(payload)
        .with_provenance(provenance)
        .with_valid_to(valid_to)
        .with_tombstone(tombstone))
}

fn encode_provenance(out: &mut Vec<u8>, provenance: &Provenance) {
    let mut flags = 0u8;
    if provenance.authoring.is_some() {
        flags |= 1;
    }
    if provenance.computation.is_some() {
        flags |= 2;
    }
    out.push(flags);
    if let Some(authoring) = &provenance.authoring {
        out.extend_from_slice(&authoring.frame_id.0.to_le_bytes());
        out.extend_from_slice(&authoring.as_of.stamp().pack().to_le_bytes());
    }
    if let Some(computation) = &provenance.computation {
        write_u32(out, computation.inputs.len() as u32);
        for pin in &computation.inputs {
            out.extend_from_slice(&pin.node.raw().to_le_bytes());
            out.extend_from_slice(&pin.revision.stamp().pack().to_le_bytes());
        }
    }
}

fn decode_provenance(cur: &mut Cursor<'_>) -> Result<Provenance, ClaimCodecError> {
    let flags = cur.u8()?;
    let authoring = if flags & 1 != 0 {
        Some(AuthoringFrameProvenance {
            frame_id: FrameId(cur.u64()?),
            as_of: RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(cur.u128()?)),
        })
    } else {
        None
    };
    let computation = if flags & 2 != 0 {
        // node u128 + revision u128.
        let n = cur.count(32)?;
        let mut inputs = Vec::with_capacity(n);
        for _ in 0..n {
            inputs.push(crate::computation::InputPin {
                node: NodeId::from_raw(cur.u128()?),
                revision: RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(cur.u128()?)),
            });
        }
        Some(crate::computation::ComputationProvenance { inputs })
    } else {
        None
    };
    Ok(Provenance {
        authoring,
        computation,
    })
}

struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Cursor<'_> {
    fn u8(&mut self) -> Result<u8, ClaimCodecError> {
        let b = *self.bytes.get(self.at).ok_or(ClaimCodecError::Truncated)?;
        self.at += 1;
        Ok(b)
    }
    fn u32(&mut self) -> Result<u32, ClaimCodecError> {
        let raw = self.bytes(4)?;
        Ok(u32::from_le_bytes(raw.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, ClaimCodecError> {
        let raw = self.bytes(8)?;
        Ok(u64::from_le_bytes(raw.try_into().unwrap()))
    }
    fn u128(&mut self) -> Result<u128, ClaimCodecError> {
        let raw = self.bytes(16)?;
        Ok(u128::from_le_bytes(raw.try_into().unwrap()))
    }
    /// A `u32` element count that the bytes left can hold, checked before
    /// any allocation. `min_bytes` is the smallest encoding of one element.
    fn count(&mut self, min_bytes: usize) -> Result<usize, ClaimCodecError> {
        let count = self.u32()? as usize;
        let left = self.bytes.len() - self.at;
        if count.saturating_mul(min_bytes.max(1)) > left {
            return Err(ClaimCodecError::Truncated);
        }
        Ok(count)
    }
    fn bytes(&mut self, n: usize) -> Result<&[u8], ClaimCodecError> {
        let end = self.at.checked_add(n).ok_or(ClaimCodecError::Truncated)?;
        if end > self.bytes.len() {
            return Err(ClaimCodecError::Truncated);
        }
        let slice = &self.bytes[self.at..end];
        self.at = end;
        Ok(slice)
    }
    fn str(&mut self) -> Result<String, ClaimCodecError> {
        let len = self.u32()? as usize;
        let raw = self.bytes(len)?;
        String::from_utf8(raw.to_vec()).map_err(|_| ClaimCodecError::BadUtf8)
    }
}

fn write_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn write_str(out: &mut Vec<u8>, value: &str) {
    write_u32(out, value.len() as u32);
    out.extend_from_slice(value.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::computation::{ComputationProvenance, InputPin};
    use crate::kind::Polarity;
    use crate::tags::{TagId, TagSet};

    fn sample(seed: u64) -> Claim {
        let mut tags = TagSet::new();
        tags.insert(TagId((seed as u32) % 50 + 1), seed);
        let mut endpoint_tags = TagSet::new();
        endpoint_tags.insert(TagId(1), seed ^ 3);
        Claim::new(
            NodeId::from_raw(seed as u128 * 17 + 1),
            RevisionId::legacy(seed),
            SpaceId(seed % 5),
            Kind::new(format!("kind-{seed}")),
        )
        .with_directionality(if seed % 2 == 0 {
            Directionality::Undirected
        } else {
            Directionality::Directed
        })
        .with_endpoints(vec![
            Endpoint::new(Role::new("a"), NodeId::from_raw(seed as u128 + 10))
                .with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("b"), NodeId::from_raw(seed as u128 + 11))
                .with_polarity(Polarity::Head)
                .with_tags(endpoint_tags),
        ])
        .with_tags(tags)
        .with_payload(seed.to_le_bytes().to_vec())
        .with_provenance(Provenance {
            authoring: Some(AuthoringFrameProvenance {
                frame_id: FrameId(seed),
                as_of: RevisionId::legacy(1),
            }),
            computation: Some(ComputationProvenance {
                inputs: vec![InputPin {
                    node: NodeId::from_raw(99),
                    revision: RevisionId::legacy(2),
                }],
            }),
        })
        .with_valid_to(Some(RevisionId::legacy(seed + 5)))
        .with_tombstone(seed % 3 == 0)
    }

    #[test]
    fn random_claims_roundtrip() {
        for seed in 0..64u64 {
            let claim = sample(seed);
            let bytes = encode_claim(&claim);
            assert_eq!(bytes[0], CLAIM_CODEC_VERSION);
            assert_eq!(decode_claim(&bytes).unwrap(), claim);
        }
    }

    #[test]
    fn unknown_version_is_a_typed_error() {
        let mut bytes = encode_claim(&sample(1));
        bytes[0] = 99;
        assert_eq!(
            decode_claim(&bytes).unwrap_err(),
            ClaimCodecError::UnknownVersion(99)
        );
    }
}
