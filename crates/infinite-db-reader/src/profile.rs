//! How claims become structure (D-R5).
//!
//! A profile is data. The built-in functions are that data for the common
//! families. The byte encoding is owned by this crate. With
//! `profiles-as-claims`, the same bytes are the payload of a `reader_profile`
//! claim (INV-R-PROFILE-EQUIV).

use std::collections::BTreeMap;

#[cfg(feature = "profiles-as-claims")]
use infinite_db::claim::Claim;
#[cfg(feature = "profiles-as-claims")]
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
#[cfg(feature = "profiles-as-claims")]
use infinite_db::kind::Kind;
use infinite_db::kind::{Directionality, Polarity};
use infinite_db::tags::TagId;

use crate::ReaderError;
use crate::registry::TagRegistry;
use crate::select::Selector;

/// How a hypergraph view answers adjacency (D-R11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Expansion {
    /// The hyperedge becomes a node. Lossless.
    Star,
    /// Every pair of endpoints becomes an edge.
    Clique,
    /// Each tail paired with each head.
    Directed,
}

/// Named interpretation of a claim set.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Profile {
    /// Display name.
    pub name: String,
    /// Which claims are link edges.
    pub edge: Selector,
    /// Kinds that count as nodes even with no endpoints.
    pub node_kinds: Vec<String>,
    /// Role name to polarity, used when the stored polarity is neutral.
    pub role_polarity: BTreeMap<String, Polarity>,
    /// Kind of a containment edge. Default `place`.
    pub containment_kind: String,
    /// Kinds that mean higraph membership. Default `member`.
    pub membership_kinds: Vec<String>,
    /// Tag whose value is [`crate::ATTACH_BOUNDARY`] or [`crate::ATTACH_DISTRIBUTIVE`].
    pub attachment_tag: TagId,
    /// Tag whose value labels an orthogonal region.
    pub region_tag: TagId,
    /// Kind of an AND/OR region decomposition claim.
    pub decomposition_kind: String,
    /// Kind of a declared port claim.
    pub port_kind: String,
    /// Tag whose value is a composition site index.
    pub site_tag: TagId,
    /// Tag whose value is an open link name.
    pub name_tag: TagId,
    /// Tag whose value is an edge weight. Missing means weight 1.
    pub weight_tag: TagId,
    /// Adjacency rule for hyper views.
    pub expansion: Expansion,
    /// Keep only arity-2 edges.
    pub binary_only: bool,
    /// Keep parallel edges. False merges them, which needs a seal.
    pub keep_parallel: bool,
}

impl Profile {
    /// Undirected simple graph. Parallel edges merge.
    pub fn graph() -> Self {
        Self::binary("graph", Directionality::Undirected, false, Expansion::Star)
    }

    /// Directed simple graph. Parallel edges in the same direction merge.
    pub fn digraph() -> Self {
        Self::binary(
            "digraph",
            Directionality::Directed,
            false,
            Expansion::Directed,
        )
    }

    /// Undirected graph that keeps parallel edges.
    pub fn multigraph() -> Self {
        Self::binary(
            "multigraph",
            Directionality::Undirected,
            true,
            Expansion::Star,
        )
    }

    /// Undirected hypergraph. Adjacency uses star expansion.
    pub fn hypergraph() -> Self {
        Self::hyper("hypergraph", Directionality::Undirected, Expansion::Star)
    }

    /// Directed hypergraph. Adjacency pairs each tail with each head.
    pub fn directed_hypergraph() -> Self {
        Self::hyper(
            "directed_hypergraph",
            Directionality::Directed,
            Expansion::Directed,
        )
    }

    /// Place edges only.
    pub fn place_forest() -> Self {
        let mut profile = Self::base("place_forest", Selector::False, Expansion::Star);
        profile.binary_only = false;
        profile.keep_parallel = true;
        profile
    }

    /// Place forest plus undirected link hypergraph.
    pub fn bigraph() -> Self {
        let mut profile = Self::hypergraph();
        profile.name = "bigraph".into();
        profile
    }

    /// Bigraph plus membership, attachment, and regions.
    ///
    /// Neutral endpoints named `blob` or `container` are tails, and `part` or
    /// `member` are heads. A member claim that still has no tail or no head is
    /// reported, not dropped.
    pub fn higraph() -> Self {
        let mut profile = Self::bigraph();
        profile.name = "higraph".into();
        profile.role_polarity.insert("blob".into(), Polarity::Tail);
        profile
            .role_polarity
            .insert("container".into(), Polarity::Tail);
        profile.role_polarity.insert("part".into(), Polarity::Head);
        profile
            .role_polarity
            .insert("member".into(), Polarity::Head);
        profile
    }

    /// Replace the weight tag. Profiles stay constructible when fields are added.
    pub fn with_weight_tag(mut self, tag: TagId) -> Self {
        self.weight_tag = tag;
        self
    }

    /// Stable bytes. Round-trips through [`Self::decode`].
    pub fn encode(&self) -> Vec<u8> {
        let mut out = b"RPROF".to_vec();
        out.push(1);
        crate::registry::write_str(&mut out, &self.name);
        self.edge.encode(&mut out);
        write_strings(&mut out, &self.node_kinds);
        out.extend_from_slice(&(self.role_polarity.len() as u16).to_le_bytes());
        for (role, polarity) in &self.role_polarity {
            crate::registry::write_str(&mut out, role);
            out.push(match polarity {
                Polarity::Tail => 0,
                Polarity::Head => 1,
                Polarity::Neutral => 2,
            });
        }
        crate::registry::write_str(&mut out, &self.containment_kind);
        write_strings(&mut out, &self.membership_kinds);
        for tag in [
            self.attachment_tag,
            self.region_tag,
            self.site_tag,
            self.name_tag,
            self.weight_tag,
        ] {
            out.extend_from_slice(&tag.0.to_le_bytes());
        }
        crate::registry::write_str(&mut out, &self.decomposition_kind);
        crate::registry::write_str(&mut out, &self.port_kind);
        out.push(match self.expansion {
            Expansion::Star => 0,
            Expansion::Clique => 1,
            Expansion::Directed => 2,
        });
        out.push(u8::from(self.binary_only));
        out.push(u8::from(self.keep_parallel));
        out
    }

    /// Inverse of [`Self::encode`].
    pub fn decode(bytes: &[u8]) -> Result<Self, ReaderError> {
        if bytes.len() < 6 || &bytes[..5] != b"RPROF" || bytes[5] != 1 {
            return Err(ReaderError::BadEncoding("profile magic".into()));
        }
        let mut at = 6;
        let name = read_name(bytes, &mut at)?;
        let edge = Selector::decode(bytes, &mut at)?;
        let node_kinds = read_strings(bytes, &mut at)?;
        let roles = read_u16(bytes, &mut at)? as usize;
        let mut role_polarity = BTreeMap::new();
        for _ in 0..roles {
            let role = read_name(bytes, &mut at)?;
            let byte = *bytes.get(at).ok_or_else(bad)?;
            at += 1;
            let polarity = match byte {
                0 => Polarity::Tail,
                1 => Polarity::Head,
                2 => Polarity::Neutral,
                _ => return Err(bad()),
            };
            role_polarity.insert(role, polarity);
        }
        let containment_kind = read_name(bytes, &mut at)?;
        let membership_kinds = read_strings(bytes, &mut at)?;
        let attachment_tag = TagId(read_u32(bytes, &mut at)?);
        let region_tag = TagId(read_u32(bytes, &mut at)?);
        let site_tag = TagId(read_u32(bytes, &mut at)?);
        let name_tag = TagId(read_u32(bytes, &mut at)?);
        let weight_tag = TagId(read_u32(bytes, &mut at)?);
        let decomposition_kind = read_name(bytes, &mut at)?;
        let port_kind = read_name(bytes, &mut at)?;
        let expansion = match *bytes.get(at).ok_or_else(bad)? {
            0 => Expansion::Star,
            1 => Expansion::Clique,
            2 => Expansion::Directed,
            _ => return Err(bad()),
        };
        at += 1;
        let binary_only = *bytes.get(at).ok_or_else(bad)? != 0;
        at += 1;
        let keep_parallel = *bytes.get(at).ok_or_else(bad)? != 0;
        Ok(Self {
            name,
            edge,
            node_kinds,
            role_polarity,
            containment_kind,
            membership_kinds,
            attachment_tag,
            region_tag,
            decomposition_kind,
            port_kind,
            site_tag,
            name_tag,
            weight_tag,
            expansion,
            binary_only,
            keep_parallel,
        })
    }

    fn base(name: &str, edge: Selector, expansion: Expansion) -> Self {
        Self {
            name: name.to_string(),
            edge,
            node_kinds: Vec::new(),
            role_polarity: BTreeMap::new(),
            containment_kind: "place".into(),
            membership_kinds: vec!["member".into()],
            attachment_tag: TagRegistry::reader_tag("attach").unwrap(),
            region_tag: TagRegistry::reader_tag("region").unwrap(),
            decomposition_kind: "decomposition".into(),
            port_kind: "port".into(),
            site_tag: TagRegistry::reader_tag("site").unwrap(),
            name_tag: TagRegistry::reader_tag("name").unwrap(),
            weight_tag: TagRegistry::reader_tag("weight").unwrap(),
            expansion,
            binary_only: false,
            keep_parallel: true,
        }
    }

    fn binary(
        name: &str,
        direction: Directionality,
        keep_parallel: bool,
        expansion: Expansion,
    ) -> Self {
        let mut profile = Self::base(
            name,
            link_selector(Selector::ArityEq(2), direction),
            expansion,
        );
        profile.binary_only = true;
        profile.keep_parallel = keep_parallel;
        profile
    }

    fn hyper(name: &str, direction: Directionality, expansion: Expansion) -> Self {
        let mut profile = Self::base(
            name,
            link_selector(Selector::ArityAtLeast(2), direction),
            expansion,
        );
        profile.binary_only = false;
        profile.keep_parallel = true;
        profile
    }
}

/// Kinds that are never link edges in a built-in profile.
///
/// `member` is membership, read by the higraph profile. `place` is containment.
pub fn excluded_link_kinds() -> Vec<String> {
    ["chart", "place", "judgment", "error", "frame", "member"]
        .into_iter()
        .map(str::to_string)
        .collect()
}

fn link_selector(arity: Selector, direction: Directionality) -> Selector {
    Selector::All(vec![
        Selector::KindOutside(excluded_link_kinds()),
        arity,
        Selector::Direction(direction),
    ])
}

fn write_strings(out: &mut Vec<u8>, values: &[String]) {
    out.extend_from_slice(&(values.len() as u16).to_le_bytes());
    for value in values {
        crate::registry::write_str(out, value);
    }
}

fn read_strings(bytes: &[u8], at: &mut usize) -> Result<Vec<String>, ReaderError> {
    let n = read_u16(bytes, at)? as usize;
    let mut values = Vec::with_capacity(n);
    for _ in 0..n {
        values.push(read_name(bytes, at)?);
    }
    Ok(values)
}

fn read_name(bytes: &[u8], at: &mut usize) -> Result<String, ReaderError> {
    crate::registry::read_str(bytes, at).map_err(|err| ReaderError::BadEncoding(err.to_string()))
}

fn read_u16(bytes: &[u8], at: &mut usize) -> Result<u16, ReaderError> {
    if *at + 2 > bytes.len() {
        return Err(bad());
    }
    let value = u16::from_le_bytes([bytes[*at], bytes[*at + 1]]);
    *at += 2;
    Ok(value)
}

fn read_u32(bytes: &[u8], at: &mut usize) -> Result<u32, ReaderError> {
    if *at + 4 > bytes.len() {
        return Err(bad());
    }
    let value = u32::from_le_bytes(bytes[*at..*at + 4].try_into().unwrap());
    *at += 4;
    Ok(value)
}

fn bad() -> ReaderError {
    ReaderError::BadEncoding("profile".into())
}

/// A `reader_profile` claim carrying `profile`.
#[cfg(feature = "profiles-as-claims")]
pub fn to_claim(profile: &Profile, id: NodeId, scope: SpaceId) -> Claim {
    Claim::new(
        id,
        RevisionId::legacy(1),
        scope,
        Kind::new("reader_profile"),
    )
    .with_payload(profile.encode())
}

/// Profile stored by [`to_claim`].
#[cfg(feature = "profiles-as-claims")]
pub fn from_claim(claim: &Claim) -> Result<Profile, ReaderError> {
    if claim.kind().as_str() != "reader_profile" {
        return Err(ReaderError::BadEncoding("not a reader_profile".into()));
    }
    Profile::decode(claim.payload())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn built_ins_roundtrip_their_encoding() {
        for profile in [
            Profile::graph(),
            Profile::digraph(),
            Profile::multigraph(),
            Profile::hypergraph(),
            Profile::directed_hypergraph(),
            Profile::place_forest(),
            Profile::bigraph(),
            Profile::higraph(),
        ] {
            let bytes = profile.encode();
            assert_eq!(Profile::decode(&bytes).unwrap(), profile);
        }
    }

    #[test]
    fn graph_profile_golden_bytes() {
        let bytes = Profile::graph().encode();
        assert_eq!(
            &bytes[..6],
            b"RPROF\x01",
            "magic drifted: {}",
            bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
        );
        assert_eq!(bytes, GRAPH_PROFILE_GOLDEN);
    }

    /// Pinned verbatim. Regenerate only when the encoding version changes.
    const GRAPH_PROFILE_GOLDEN: &[u8] = &[
        82, 80, 82, 79, 70, 1, 5, 0, 103, 114, 97, 112, 104, 12, 3, 0, 15, 6, 0, 5, 0, 99, 104, 97,
        114, 116, 5, 0, 112, 108, 97, 99, 101, 8, 0, 106, 117, 100, 103, 109, 101, 110, 116, 5, 0,
        101, 114, 114, 111, 114, 5, 0, 102, 114, 97, 109, 101, 6, 0, 109, 101, 109, 98, 101, 114,
        10, 2, 0, 9, 0, 0, 0, 0, 0, 5, 0, 112, 108, 97, 99, 101, 1, 0, 6, 0, 109, 101, 109, 98,
        101, 114, 0, 0, 0, 1, 1, 0, 0, 1, 2, 0, 0, 1, 3, 0, 0, 1, 4, 0, 0, 1, 13, 0, 100, 101, 99,
        111, 109, 112, 111, 115, 105, 116, 105, 111, 110, 4, 0, 112, 111, 114, 116, 0, 1, 0,
    ];
}
