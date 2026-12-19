//! Namespaced tag ids (D-R6).
//!
//! Storage reserves no tag ids. This registry hands them out in disjoint
//! ranges so a domain kit cannot collide with the reader crate or with
//! another kit (INV-R-TAG-NAMESPACE).
//!
//! Ids below [`TagRegistry::APP_TAG_END`] are application-owned. A kit
//! namespace must sit entirely at or above that bound, or entirely inside
//! the application band. Built-in reader profiles only read tags in the
//! reader range.
//!
//! Ids inside a namespace are `H(namespace, name) mod span`. A span of `S`
//! ids has about a 50% chance of a collision by `1.2 * sqrt(S)` names: 256
//! ids collide by roughly 19 names. Prefer a span of 2^16 or wider.
//! [`TagRegistry::register_namespace`] refuses a span below 2^12, except the
//! built-in reader range.

use std::collections::BTreeMap;

use infinite_db::claim::Claim;
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::Kind;
use infinite_db::tags::TagId;

/// Endpoint tag value for a boundary attachment.
pub const ATTACH_BOUNDARY: u64 = 1;
/// Endpoint tag value for a distributive attachment.
pub const ATTACH_DISTRIBUTIVE: u64 = 2;

const READER_NS: &str = "reader";
const READER_START: u32 = 0x0100_0000;
const READER_END: u32 = 0x0101_0000;
/// First id that is not application-owned. Equal to the reader range start.
pub const APP_TAG_END: u32 = READER_START;
const PRESET: &[&str] = &["attach", "region", "site", "name", "weight", "profile"];

/// A name in a namespace already has an id, or the range cannot accept it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RegistryError {
    /// The namespace was not registered.
    UnknownNamespace(String),
    /// The range overlaps a namespace that already owns those ids.
    OverlappingRange {
        /// The namespace that already owns the range.
        existing: String,
        /// The namespace that was refused.
        requested: String,
    },
    /// The namespace has no unused ids left.
    Exhausted(String),
    /// `H(namespace, name)` landed on an id another name already holds.
    IdCollision {
        /// Namespace the collision was found in.
        namespace: String,
        /// Name that was refused.
        name: String,
        /// The id both names hashed to.
        id: TagId,
    },
    /// The payload was not a registry claim.
    BadClaim,
    /// The span is below 2^12. Collisions become likely long before the range fills.
    NarrowSpan {
        /// Namespace that was refused.
        namespace: String,
        /// `end - start`.
        span: u32,
    },
}

impl std::fmt::Display for RegistryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegistryError::UnknownNamespace(name) => write!(f, "unknown tag namespace {name}"),
            RegistryError::OverlappingRange {
                existing,
                requested,
            } => {
                write!(f, "namespace {requested} overlaps {existing}")
            }
            RegistryError::Exhausted(name) => write!(f, "tag namespace {name} is exhausted"),
            RegistryError::IdCollision {
                namespace,
                name,
                id,
            } => write!(f, "tag {namespace}/{name} collides on {}", id.0),
            RegistryError::BadClaim => write!(f, "tag registry claim is malformed"),
            RegistryError::NarrowSpan { namespace, span } => {
                write!(
                    f,
                    "tag namespace {namespace} spans {span} ids; use at least 4096"
                )
            }
        }
    }
}

impl std::error::Error for RegistryError {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Namespace {
    start: u32,
    end: u32,
    next: u32,
    names: BTreeMap<String, TagId>,
}

/// Maps `(namespace, name)` to a `TagId`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagRegistry {
    namespaces: BTreeMap<String, Namespace>,
}

impl Default for TagRegistry {
    fn default() -> Self {
        Self::with_reader_namespace()
    }
}

impl TagRegistry {
    /// First id that is not application-owned.
    pub const APP_TAG_END: u32 = APP_TAG_END;

    /// Reader tags only. Domain kits register their own ranges.
    pub fn with_reader_namespace() -> Self {
        let mut names = BTreeMap::new();
        let mut next = READER_START;
        for name in PRESET {
            names.insert((*name).to_string(), TagId(next));
            next += 1;
        }
        let mut namespaces = BTreeMap::new();
        namespaces.insert(
            READER_NS.to_string(),
            Namespace {
                start: READER_START,
                end: READER_END,
                next,
                names,
            },
        );
        Self { namespaces }
    }

    /// The id assigned to a reader preset, if `name` is one of them.
    pub fn reader_tag(name: &str) -> Option<TagId> {
        PRESET
            .iter()
            .position(|preset| *preset == name)
            .map(|index| TagId(READER_START + index as u32))
    }

    /// Reserve `[start, end)` for `namespace`.
    pub fn register_namespace(
        &mut self,
        namespace: &str,
        start: u32,
        end: u32,
    ) -> Result<(), RegistryError> {
        if end <= start {
            return Err(RegistryError::Exhausted(namespace.to_string()));
        }
        if let Some(existing) = self.namespaces.get(namespace) {
            if existing.start == start && existing.end == end {
                return Ok(());
            }
            return Err(RegistryError::OverlappingRange {
                existing: namespace.to_string(),
                requested: namespace.to_string(),
            });
        }
        for (name, ns) in &self.namespaces {
            let overlaps = start < ns.end && ns.start < end;
            if overlaps {
                return Err(RegistryError::OverlappingRange {
                    existing: name.clone(),
                    requested: namespace.to_string(),
                });
            }
        }
        if straddles_app_band(start, end) {
            return Err(RegistryError::OverlappingRange {
                existing: "application".into(),
                requested: namespace.to_string(),
            });
        }
        let span = end.saturating_sub(start);
        if namespace != READER_NS && span < 1 << 12 {
            return Err(RegistryError::NarrowSpan {
                namespace: namespace.to_string(),
                span,
            });
        }
        self.namespaces.insert(
            namespace.to_string(),
            Namespace {
                start,
                end,
                next: start,
                names: BTreeMap::new(),
            },
        );
        Ok(())
    }

    /// The id for `(namespace, name)`, allocating one on first use.
    pub fn register(&mut self, namespace: &str, name: &str) -> Result<TagId, RegistryError> {
        let ns = self
            .namespaces
            .get_mut(namespace)
            .ok_or_else(|| RegistryError::UnknownNamespace(namespace.to_string()))?;
        if let Some(id) = ns.names.get(name) {
            return Ok(*id);
        }
        let span = ns.end.saturating_sub(ns.start);
        if span == 0 {
            return Err(RegistryError::Exhausted(namespace.to_string()));
        }
        let id = TagId(
            ns.start
                .saturating_add(content_hash(namespace, name) % span),
        );
        if let Some((held, _)) = ns.names.iter().find(|(_, held)| **held == id) {
            return Err(RegistryError::IdCollision {
                namespace: namespace.to_string(),
                name: name.to_string(),
                id: {
                    let _ = held;
                    id
                },
            });
        }
        ns.names.insert(name.to_string(), id);
        Ok(id)
    }

    /// Every id currently handed out. Sorted, unique.
    pub fn ids(&self) -> Vec<TagId> {
        let mut ids: Vec<TagId> = self
            .namespaces
            .values()
            .flat_map(|ns| ns.names.values().copied())
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    /// One `tag_registry` claim per namespace.
    pub fn to_claims(&self, scope: SpaceId) -> Vec<Claim> {
        self.namespaces
            .iter()
            .map(|(name, ns)| {
                Claim::new(
                    namespace_id(name),
                    RevisionId::legacy(1),
                    scope,
                    Kind::new("tag_registry"),
                )
                .with_payload(encode_namespace(name, ns))
            })
            .collect()
    }

    /// Rebuild a registry from claims produced by [`Self::to_claims`].
    ///
    /// Every non-tombstone revision of a namespace contributes its names.
    /// Two writers of the same namespace therefore keep both maps, and a
    /// shared id is [`RegistryError::IdCollision`].
    pub fn from_claims(claims: &[Claim]) -> Result<Self, RegistryError> {
        let mut grouped: BTreeMap<String, Vec<Namespace>> = BTreeMap::new();
        for claim in claims {
            if claim.kind().as_str() != "tag_registry" || claim.tombstone() {
                continue;
            }
            let (name, ns) = decode_namespace(claim.payload())?;
            grouped.entry(name).or_default().push(ns);
        }
        let mut registry = Self {
            namespaces: BTreeMap::new(),
        };
        for (name, parts) in grouped {
            let merged = union_namespace(&name, parts)?;
            for (existing_name, existing) in &registry.namespaces {
                let overlaps = merged.start < existing.end && existing.start < merged.end;
                if overlaps {
                    return Err(RegistryError::OverlappingRange {
                        existing: existing_name.clone(),
                        requested: name,
                    });
                }
            }
            if straddles_app_band(merged.start, merged.end) {
                return Err(RegistryError::OverlappingRange {
                    existing: "application".into(),
                    requested: name,
                });
            }
            registry.namespaces.insert(name, merged);
        }
        if !registry.namespaces.contains_key(READER_NS) {
            let preset = Self::with_reader_namespace();
            registry
                .namespaces
                .insert(READER_NS.to_string(), preset.namespaces[READER_NS].clone());
        }
        Ok(registry)
    }
}

fn straddles_app_band(start: u32, end: u32) -> bool {
    start < APP_TAG_END && end > APP_TAG_END
}

fn union_namespace(namespace: &str, parts: Vec<Namespace>) -> Result<Namespace, RegistryError> {
    let mut parts = parts.into_iter();
    let Some(mut merged) = parts.next() else {
        return Err(RegistryError::BadClaim);
    };
    for extra in parts {
        if extra.start != merged.start || extra.end != merged.end {
            let overlaps = extra.start < merged.end && merged.start < extra.end;
            if overlaps || extra.start == merged.start {
                return Err(RegistryError::OverlappingRange {
                    existing: namespace.to_string(),
                    requested: namespace.to_string(),
                });
            }
        }
        merged.next = merged.next.max(extra.next);
        for (name, id) in extra.names {
            if let Some(previous) = merged.names.get(&name) {
                if *previous != id {
                    return Err(RegistryError::IdCollision {
                        namespace: namespace.to_string(),
                        name,
                        id,
                    });
                }
                continue;
            }
            if merged.names.values().any(|held| *held == id) {
                return Err(RegistryError::IdCollision {
                    namespace: namespace.to_string(),
                    name,
                    id,
                });
            }
            merged.names.insert(name, id);
        }
    }
    Ok(merged)
}

fn content_hash(namespace: &str, name: &str) -> u32 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in namespace
        .bytes()
        .chain(std::iter::once(0xff))
        .chain(name.bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash as u32
}

fn namespace_id(name: &str) -> NodeId {
    let mut hash = 0xcbf29ce484222325u128;
    for byte in name.as_bytes() {
        hash ^= u128::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    NodeId::from_raw(hash)
}

fn encode_namespace(name: &str, ns: &Namespace) -> Vec<u8> {
    let mut out = b"TREG1".to_vec();
    write_str(&mut out, name);
    out.extend_from_slice(&ns.start.to_le_bytes());
    out.extend_from_slice(&ns.end.to_le_bytes());
    out.extend_from_slice(&ns.next.to_le_bytes());
    out.extend_from_slice(&(ns.names.len() as u32).to_le_bytes());
    for (name, id) in &ns.names {
        write_str(&mut out, name);
        out.extend_from_slice(&id.0.to_le_bytes());
    }
    out
}

fn decode_namespace(bytes: &[u8]) -> Result<(String, Namespace), RegistryError> {
    if bytes.len() < 5 || &bytes[..5] != b"TREG1" {
        return Err(RegistryError::BadClaim);
    }
    let mut at = 5;
    let name = read_str(bytes, &mut at)?;
    let start = read_u32(bytes, &mut at)?;
    let end = read_u32(bytes, &mut at)?;
    let next = read_u32(bytes, &mut at)?;
    let count = read_u32(bytes, &mut at)? as usize;
    let mut names = BTreeMap::new();
    for _ in 0..count {
        let entry = read_str(bytes, &mut at)?;
        let id = TagId(read_u32(bytes, &mut at)?);
        names.insert(entry, id);
    }
    Ok((
        name,
        Namespace {
            start,
            end,
            next,
            names,
        },
    ))
}

pub(crate) fn write_str(out: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    out.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(bytes);
}

pub(crate) fn read_str(bytes: &[u8], at: &mut usize) -> Result<String, RegistryError> {
    if *at + 2 > bytes.len() {
        return Err(RegistryError::BadClaim);
    }
    let len = u16::from_le_bytes([bytes[*at], bytes[*at + 1]]) as usize;
    *at += 2;
    if *at + len > bytes.len() {
        return Err(RegistryError::BadClaim);
    }
    let text = std::str::from_utf8(&bytes[*at..*at + len]).map_err(|_| RegistryError::BadClaim)?;
    *at += len;
    Ok(text.to_string())
}

fn read_u32(bytes: &[u8], at: &mut usize) -> Result<u32, RegistryError> {
    if *at + 4 > bytes.len() {
        return Err(RegistryError::BadClaim);
    }
    let value = u32::from_le_bytes(bytes[*at..*at + 4].try_into().unwrap());
    *at += 4;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_namespaces_cannot_share_an_id() {
        let mut registry = TagRegistry::with_reader_namespace();
        registry
            .register_namespace("aec", 0x0200_0000, 0x0200_1000)
            .unwrap();
        let overlap = registry.register_namespace("codes", 0x0200_0080, 0x0200_0200);
        assert!(matches!(
            overlap,
            Err(RegistryError::OverlappingRange { .. })
        ));
        let wall = registry.register("aec", "wall").unwrap();
        let slab = registry.register("aec", "slab").unwrap();
        let attach = registry.register("reader", "attach").unwrap();
        assert_ne!(wall, slab);
        assert_ne!(wall, attach);
        assert_eq!(attach, TagRegistry::reader_tag("attach").unwrap());
        let mut ids = registry.ids();
        let before = ids.len();
        ids.dedup();
        assert_eq!(ids.len(), before);
        assert!(TagRegistry::reader_tag("weight").unwrap().0 >= TagRegistry::APP_TAG_END);
    }

    #[test]
    fn a_kit_range_cannot_straddle_the_application_band() {
        let mut registry = TagRegistry::with_reader_namespace();
        let straddle = registry.register_namespace("kit", 0x00FF_F000, 0x0100_1000);
        assert!(matches!(
            straddle,
            Err(RegistryError::OverlappingRange { .. })
        ));
        registry
            .register_namespace("app", 0x0000_1000, 0x0000_2000)
            .unwrap();
        let app = registry.register("app", "space").unwrap();
        assert!(app.0 < TagRegistry::APP_TAG_END);
        registry
            .register_namespace("kit", 0x0200_0000, 0x0200_1000)
            .unwrap();
        let kit = registry.register("kit", "wall").unwrap();
        assert!(kit.0 >= TagRegistry::APP_TAG_END);
        assert_eq!(
            TagRegistry::reader_tag("attach").unwrap(),
            registry.register("reader", "attach").unwrap()
        );
    }

    #[test]
    fn a_reopened_registry_returns_the_same_ids() {
        let mut registry = TagRegistry::with_reader_namespace();
        registry
            .register_namespace("ses", 0x0300_0000, 0x0300_1000)
            .unwrap();
        let storey = registry.register("ses", "storey").unwrap();
        let claims = registry.to_claims(SpaceId(1));
        let mut reopened = TagRegistry::from_claims(&claims).unwrap();
        assert_eq!(reopened.register("ses", "storey").unwrap(), storey);
        assert_eq!(
            reopened.register("reader", "weight").unwrap(),
            TagRegistry::reader_tag("weight").unwrap()
        );
        assert_eq!(reopened, registry);
    }

    #[test]
    fn an_older_revision_cannot_roll_ids_back() {
        let mut registry = TagRegistry::with_reader_namespace();
        registry
            .register_namespace("ses", 0x0300_0000, 0x0300_1000)
            .unwrap();
        let storey = registry.register("ses", "storey").unwrap();
        let older = registry.to_claims(SpaceId(1));
        let extra = registry.register("ses", "beam").unwrap();
        let newer: Vec<Claim> = registry
            .to_claims(SpaceId(1))
            .into_iter()
            .map(|claim| claim.at_revision(RevisionId::legacy(2)))
            .collect();
        let mut reversed = newer.clone();
        reversed.extend(older);
        reversed.reverse();
        let mut loaded = TagRegistry::from_claims(&reversed).unwrap();
        assert_eq!(loaded.register("ses", "storey").unwrap(), storey);
        assert_eq!(loaded.register("ses", "beam").unwrap(), extra);
    }

    #[test]
    fn a_cross_namespace_overlap_on_reload_is_an_error() {
        let mut left = TagRegistry::with_reader_namespace();
        left.register_namespace("a", 0x0400_0000, 0x0400_1000)
            .unwrap();
        let mut right = TagRegistry::with_reader_namespace();
        right
            .register_namespace("b", 0x0400_0800, 0x0400_1800)
            .unwrap();
        let mut claims = left.to_claims(SpaceId(1));
        for claim in right.to_claims(SpaceId(1)) {
            let (name, _) = decode_namespace(claim.payload()).unwrap();
            if name != READER_NS {
                claims.push(claim);
            }
        }
        let err = TagRegistry::from_claims(&claims).unwrap_err();
        assert!(matches!(err, RegistryError::OverlappingRange { .. }));
    }

    #[test]
    fn two_registries_agree_without_sharing_a_counter() {
        let mut left = TagRegistry::with_reader_namespace();
        let mut right = TagRegistry::with_reader_namespace();
        left.register_namespace("app", 0x0500_0000, 0x0500_1000)
            .unwrap();
        right
            .register_namespace("app", 0x0500_0000, 0x0500_1000)
            .unwrap();
        for name in ["wall", "slab", "beam", "storey"] {
            assert_eq!(
                left.register("app", name).unwrap(),
                right.register("app", name).unwrap()
            );
        }
    }
}
