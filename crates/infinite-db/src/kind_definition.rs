//! Kinds that describe themselves (CF9, D-050-61).
//!
//! A payload is opaque bytes, which keeps the ledger neutral, but nothing
//! in a claim says how to read them. A claim of kind `idb:kind_definition`
//! names a kind and says how its payload is encoded, which roles it
//! expects, which way its edges run, who owns it and what it means. The
//! database then carries its own dictionary, with history: a reader that
//! has the bytes but not the code can still learn what they are.
//!
//! A definition is testimony, not a rule. Storage checks only that the
//! payload is a well-formed definition; it does not refuse claims that
//! disagree with one. A later revision of the same id replaces it, and a
//! tombstone retires it.

use std::collections::BTreeMap;

use crate::claim::Claim;
use crate::claim_order::ClaimOrder;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{SystemKind, SystemKindNames};
use crate::kind_catalog::DirectionalityPolicy;

const MAGIC: &[u8; 4] = b"IDKD";
const VERSION: u8 = 1;

/// What a kind is and how to read its payload.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct KindDefinitionClaim {
    /// The kind being described, exactly as claims spell it.
    pub kind: String,
    /// How the payload bytes are encoded, in words a later reader can act
    /// on: `"utf-8 STEP arguments, IFC4"`, `"cbor"`, `"empty"`.
    pub payload_encoding: String,
    /// What a claim of this kind asserts.
    pub description: String,
    /// Who maintains the kind: a person, team, standard or kit.
    pub owner: String,
    /// The roles its endpoints use, in their usual order.
    pub roles: Vec<String>,
    /// Which way its edges run.
    pub directionality: DirectionalityPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum KindDefinitionError {
    BadMagic,
    UnknownVersion(u8),
    Truncated,
    BadUtf8,
    BadDirectionality(u8),
    EmptyKind,
    TrailingBytes,
}

impl std::fmt::Display for KindDefinitionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for KindDefinitionError {}

impl KindDefinitionClaim {
    pub fn new(kind: impl Into<String>, payload_encoding: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            payload_encoding: payload_encoding.into(),
            ..Self::default()
        }
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    pub fn with_owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = owner.into();
        self
    }

    pub fn with_roles<S: Into<String>>(mut self, roles: impl IntoIterator<Item = S>) -> Self {
        self.roles = roles.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_directionality(mut self, directionality: DirectionalityPolicy) -> Self {
        self.directionality = directionality;
        self
    }

    /// The claim that records this definition. `id` names the definition;
    /// a later revision of it changes the definition.
    pub fn claim(&self, id: NodeId, scope: SpaceId) -> Claim {
        Claim::new(
            id,
            RevisionId::ZERO,
            scope,
            SystemKind::KindDefinition.kind(),
        )
        .with_payload(self.encode())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.push(VERSION);
        put_str(&mut out, &self.kind);
        put_str(&mut out, &self.payload_encoding);
        put_str(&mut out, &self.description);
        put_str(&mut out, &self.owner);
        out.push(match self.directionality {
            DirectionalityPolicy::Free => 0,
            DirectionalityPolicy::ObligateDirected => 1,
            DirectionalityPolicy::ObligateUndirected => 2,
        });
        out.extend_from_slice(&(self.roles.len() as u32).to_le_bytes());
        for role in &self.roles {
            put_str(&mut out, role);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, KindDefinitionError> {
        let rest = bytes
            .strip_prefix(MAGIC.as_slice())
            .ok_or(KindDefinitionError::BadMagic)?;
        let (&version, rest) = rest.split_first().ok_or(KindDefinitionError::Truncated)?;
        if version != VERSION {
            return Err(KindDefinitionError::UnknownVersion(version));
        }
        let mut cur = Cursor { bytes: rest, at: 0 };
        let kind = cur.str()?;
        if kind.trim().is_empty() {
            return Err(KindDefinitionError::EmptyKind);
        }
        let payload_encoding = cur.str()?;
        let description = cur.str()?;
        let owner = cur.str()?;
        let directionality = match cur.u8()? {
            0 => DirectionalityPolicy::Free,
            1 => DirectionalityPolicy::ObligateDirected,
            2 => DirectionalityPolicy::ObligateUndirected,
            other => return Err(KindDefinitionError::BadDirectionality(other)),
        };
        let count = cur.u32()? as usize;
        // Each role is at least a 4-byte length.
        if count.saturating_mul(4) > cur.left() {
            return Err(KindDefinitionError::Truncated);
        }
        let mut roles = Vec::with_capacity(count);
        for _ in 0..count {
            roles.push(cur.str()?);
        }
        if cur.left() != 0 {
            return Err(KindDefinitionError::TrailingBytes);
        }
        Ok(Self {
            kind,
            payload_encoding,
            description,
            owner,
            roles,
            directionality,
        })
    }
}

/// The live definitions among `claims`, by the kind they describe. Each
/// definition id counts at its latest revision; a tombstone retires it.
/// Two live definitions of one kind are both kept, newest revision first,
/// so a disagreement stays visible.
pub fn live_definitions(
    claims: &[Claim],
    names: SystemKindNames,
) -> BTreeMap<String, Vec<KindDefinitionClaim>> {
    live_definitions_in(claims, names, &ClaimOrder::default())
}

/// [`live_definitions`] among claims of a ledger with this `order`.
pub(crate) fn live_definitions_in(
    claims: &[Claim],
    names: SystemKindNames,
    order: &ClaimOrder,
) -> BTreeMap<String, Vec<KindDefinitionClaim>> {
    let mut latest: BTreeMap<NodeId, &Claim> = BTreeMap::new();
    for claim in claims {
        if !names.is(claim.kind().as_str(), SystemKind::KindDefinition) {
            continue;
        }
        latest
            .entry(claim.id())
            .and_modify(|current| {
                if order.is_newer(claim.revision(), current.revision()) {
                    *current = claim;
                }
            })
            .or_insert(claim);
    }
    let mut live: Vec<&Claim> = latest
        .into_values()
        .filter(|claim| !claim.tombstone())
        .collect();
    live.sort_by(|a, b| order.compare(b.revision(), a.revision()));
    let mut out: BTreeMap<String, Vec<KindDefinitionClaim>> = BTreeMap::new();
    for claim in live {
        if let Ok(definition) = KindDefinitionClaim::decode(claim.payload()) {
            out.entry(definition.kind.clone())
                .or_default()
                .push(definition);
        }
    }
    out
}

fn put_str(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.extend_from_slice(value.as_bytes());
}

struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Cursor<'_> {
    fn left(&self) -> usize {
        self.bytes.len() - self.at
    }
    fn take(&mut self, n: usize) -> Result<&[u8], KindDefinitionError> {
        if n > self.left() {
            return Err(KindDefinitionError::Truncated);
        }
        let slice = &self.bytes[self.at..self.at + n];
        self.at += n;
        Ok(slice)
    }
    fn u8(&mut self) -> Result<u8, KindDefinitionError> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, KindDefinitionError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn str(&mut self) -> Result<String, KindDefinitionError> {
        let len = self.u32()? as usize;
        String::from_utf8(self.take(len)?.to_vec()).map_err(|_| KindDefinitionError::BadUtf8)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wall() -> KindDefinitionClaim {
        KindDefinitionClaim::new("IfcWall", "utf-8 STEP arguments, IFC4")
            .with_description("A vertical construction that bounds or subdivides space")
            .with_owner("buildingSMART IFC4")
            .with_roles(["relating", "related"])
            .with_directionality(DirectionalityPolicy::ObligateDirected)
    }

    #[test]
    fn a_definition_roundtrips() {
        let definition = wall();
        assert_eq!(
            KindDefinitionClaim::decode(&definition.encode()).unwrap(),
            definition
        );
    }

    #[test]
    fn malformed_payloads_are_typed_errors() {
        let bytes = wall().encode();
        assert_eq!(
            KindDefinitionClaim::decode(&bytes[..bytes.len() - 1]),
            Err(KindDefinitionError::Truncated)
        );
        let mut extra = bytes.clone();
        extra.push(0);
        assert_eq!(
            KindDefinitionClaim::decode(&extra),
            Err(KindDefinitionError::TrailingBytes)
        );
        assert_eq!(
            KindDefinitionClaim::decode(b"nope"),
            Err(KindDefinitionError::BadMagic)
        );
        // A role count no payload could hold is refused before allocating.
        let mut huge = MAGIC.to_vec();
        huge.push(VERSION);
        put_str(&mut huge, "x");
        for _ in 0..3 {
            put_str(&mut huge, "");
        }
        huge.push(0);
        huge.extend_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            KindDefinitionClaim::decode(&huge),
            Err(KindDefinitionError::Truncated)
        );
    }

    #[test]
    fn the_latest_live_revision_of_each_definition_counts() {
        let id = NodeId::from_raw(1);
        let first = wall().claim(id, SpaceId(1));
        let second = KindDefinitionClaim::new("IfcWall", "cbor")
            .claim(id, SpaceId(1))
            .at_revision(RevisionId::legacy(2));
        let retired = KindDefinitionClaim::new("IfcDoor", "cbor")
            .claim(NodeId::from_raw(2), SpaceId(1))
            .with_tombstone(true);
        let defs = live_definitions(&[first, second, retired], SystemKindNames::default());
        assert_eq!(defs.len(), 1);
        assert_eq!(defs["IfcWall"][0].payload_encoding, "cbor");
    }
}
