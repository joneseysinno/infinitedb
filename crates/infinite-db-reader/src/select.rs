//! Composable claim predicates.
//!
//! `Not` claims absence over a set that may still grow, so a selector that
//! contains it is sealed-only (D-R7).

use infinite_db::claim::Claim;
use infinite_db::ids::SpaceId;
use infinite_db::kind::{Directionality, Polarity};
use infinite_db::tags::TagId;

use crate::ReaderError;
use crate::mono::MonoClass;
use crate::registry::{self, RegistryError};

/// A predicate over one claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selector {
    /// Every claim.
    True,
    /// No claim.
    False,
    /// Kind text equals this string.
    Kind(String),
    /// Kind text is one of these strings.
    KindIn(Vec<String>),
    /// Kind text is outside this fixed list. Monotone: it tests one claim, it does not claim absence.
    KindOutside(Vec<String>),
    /// Claim scope.
    Scope(SpaceId),
    /// The tag is present.
    TagPresent(TagId),
    /// The tag is present and equal to `value`.
    TagEq(TagId, u64),
    /// Some endpoint has this role.
    EndpointRole(String),
    /// Some endpoint has this polarity.
    EndpointPolarity(Polarity),
    /// Claim directionality.
    Direction(Directionality),
    /// Endpoint count equals `n`.
    ArityEq(usize),
    /// Endpoint count is at least `n`.
    ArityAtLeast(usize),
    /// Every child matches.
    All(Vec<Selector>),
    /// Some child matches.
    Any(Vec<Selector>),
    /// The child does not match. Sealed-only.
    Not(Box<Selector>),
}

impl Selector {
    /// `Not(inner)`. Named `negate` so it is not mistaken for `std::ops::Not`.
    pub fn negate(inner: Selector) -> Self {
        Self::Not(Box::new(inner))
    }

    /// Monotone unless some `Not` claims absence.
    pub fn class(&self) -> MonoClass {
        match self {
            Self::Not(_) => MonoClass::NeedsSeal,
            Self::All(parts) | Self::Any(parts) => parts
                .iter()
                .fold(MonoClass::Monotone, |class, part| class.join(part.class())),
            _ => MonoClass::Monotone,
        }
    }

    /// Whether `claim` matches. This does not interpret `Not` as a global absence.
    pub fn matches(&self, claim: &Claim) -> bool {
        match self {
            Self::True => true,
            Self::False => false,
            Self::Kind(kind) => claim.kind().as_str() == kind,
            Self::KindIn(kinds) => kinds.iter().any(|kind| claim.kind().as_str() == kind),
            Self::KindOutside(kinds) => kinds.iter().all(|kind| claim.kind().as_str() != kind),
            Self::Scope(scope) => claim.scope() == *scope,
            Self::TagPresent(tag) => claim.tags().get(*tag).is_some(),
            Self::TagEq(tag, value) => claim.tags().get(*tag) == Some(*value),
            Self::EndpointRole(role) => claim
                .endpoints()
                .iter()
                .any(|endpoint| endpoint.role().as_str() == role),
            Self::EndpointPolarity(polarity) => claim
                .endpoints()
                .iter()
                .any(|endpoint| endpoint.polarity() == *polarity),
            Self::Direction(direction) => claim.directionality() == *direction,
            Self::ArityEq(n) => claim.endpoints().len() == *n,
            Self::ArityAtLeast(n) => claim.endpoints().len() >= *n,
            Self::All(parts) => parts.iter().all(|part| part.matches(claim)),
            Self::Any(parts) => parts.iter().any(|part| part.matches(claim)),
            Self::Not(inner) => !inner.matches(claim),
        }
    }

    /// Encode this selector.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::True => out.push(0),
            Self::False => out.push(1),
            Self::Kind(kind) => {
                out.push(2);
                registry::write_str(out, kind);
            }
            Self::KindIn(kinds) => encode_kinds(out, 3, kinds),
            Self::KindOutside(kinds) => encode_kinds(out, 15, kinds),
            Self::Scope(scope) => {
                out.push(4);
                out.extend_from_slice(&scope.0.to_le_bytes());
            }
            Self::TagPresent(tag) => {
                out.push(5);
                out.extend_from_slice(&tag.0.to_le_bytes());
            }
            Self::TagEq(tag, value) => {
                out.push(6);
                out.extend_from_slice(&tag.0.to_le_bytes());
                out.extend_from_slice(&value.to_le_bytes());
            }
            Self::EndpointRole(role) => {
                out.push(7);
                registry::write_str(out, role);
            }
            Self::EndpointPolarity(polarity) => {
                out.push(8);
                out.push(polarity_byte(*polarity));
            }
            Self::Direction(direction) => {
                out.push(9);
                out.push(direction_byte(*direction));
            }
            Self::ArityEq(n) => {
                out.push(10);
                out.extend_from_slice(&(*n as u16).to_le_bytes());
            }
            Self::ArityAtLeast(n) => {
                out.push(11);
                out.extend_from_slice(&(*n as u16).to_le_bytes());
            }
            Self::All(parts) => encode_group(out, 12, parts),
            Self::Any(parts) => encode_group(out, 13, parts),
            Self::Not(inner) => {
                out.push(14);
                inner.encode(out);
            }
        }
    }

    /// Decode a selector written by [`Self::encode`].
    pub fn decode(bytes: &[u8], at: &mut usize) -> Result<Self, ReaderError> {
        let tag = *bytes.get(*at).ok_or_else(bad)?;
        *at += 1;
        Ok(match tag {
            0 => Self::True,
            1 => Self::False,
            2 => Self::Kind(read_string(bytes, at)?),
            3 => Self::KindIn(decode_kinds(bytes, at)?),
            15 => Self::KindOutside(decode_kinds(bytes, at)?),
            4 => Self::Scope(SpaceId(read_u64(bytes, at)?)),
            5 => Self::TagPresent(TagId(read_u32(bytes, at)?)),
            6 => Self::TagEq(TagId(read_u32(bytes, at)?), read_u64(bytes, at)?),
            7 => Self::EndpointRole(read_string(bytes, at)?),
            8 => Self::EndpointPolarity(polarity_from(read_byte(bytes, at)?)?),
            9 => Self::Direction(direction_from(read_byte(bytes, at)?)?),
            10 => Self::ArityEq(read_u16(bytes, at)? as usize),
            11 => Self::ArityAtLeast(read_u16(bytes, at)? as usize),
            12 => Self::All(decode_group(bytes, at)?),
            13 => Self::Any(decode_group(bytes, at)?),
            14 => Self::Not(Box::new(Self::decode(bytes, at)?)),
            _ => return Err(bad()),
        })
    }
}

fn encode_kinds(out: &mut Vec<u8>, tag: u8, kinds: &[String]) {
    out.push(tag);
    out.extend_from_slice(&(kinds.len() as u16).to_le_bytes());
    for kind in kinds {
        registry::write_str(out, kind);
    }
}

fn decode_kinds(bytes: &[u8], at: &mut usize) -> Result<Vec<String>, ReaderError> {
    let n = read_u16(bytes, at)? as usize;
    let mut kinds = Vec::with_capacity(n);
    for _ in 0..n {
        kinds.push(read_string(bytes, at)?);
    }
    Ok(kinds)
}

fn encode_group(out: &mut Vec<u8>, tag: u8, parts: &[Selector]) {
    out.push(tag);
    out.extend_from_slice(&(parts.len() as u16).to_le_bytes());
    for part in parts {
        part.encode(out);
    }
}

fn decode_group(bytes: &[u8], at: &mut usize) -> Result<Vec<Selector>, ReaderError> {
    let n = read_u16(bytes, at)? as usize;
    let mut parts = Vec::with_capacity(n);
    for _ in 0..n {
        parts.push(Selector::decode(bytes, at)?);
    }
    Ok(parts)
}

fn bad() -> ReaderError {
    ReaderError::BadEncoding("selector".into())
}

fn read_string(bytes: &[u8], at: &mut usize) -> Result<String, ReaderError> {
    registry::read_str(bytes, at)
        .map_err(|err: RegistryError| ReaderError::BadEncoding(err.to_string()))
}

fn read_byte(bytes: &[u8], at: &mut usize) -> Result<u8, ReaderError> {
    let byte = *bytes.get(*at).ok_or_else(bad)?;
    *at += 1;
    Ok(byte)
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

fn read_u64(bytes: &[u8], at: &mut usize) -> Result<u64, ReaderError> {
    if *at + 8 > bytes.len() {
        return Err(bad());
    }
    let value = u64::from_le_bytes(bytes[*at..*at + 8].try_into().unwrap());
    *at += 8;
    Ok(value)
}

fn polarity_byte(polarity: Polarity) -> u8 {
    match polarity {
        Polarity::Tail => 0,
        Polarity::Head => 1,
        Polarity::Neutral => 2,
    }
}

fn polarity_from(byte: u8) -> Result<Polarity, ReaderError> {
    match byte {
        0 => Ok(Polarity::Tail),
        1 => Ok(Polarity::Head),
        2 => Ok(Polarity::Neutral),
        _ => Err(bad()),
    }
}

fn direction_byte(direction: Directionality) -> u8 {
    match direction {
        Directionality::Undirected => 0,
        Directionality::Directed => 1,
    }
}

fn direction_from(byte: u8) -> Result<Directionality, ReaderError> {
    match byte {
        0 => Ok(Directionality::Undirected),
        1 => Ok(Directionality::Directed),
        _ => Err(bad()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinite_db::claim::Endpoint;
    use infinite_db::ids::{NodeId, RevisionId};
    use infinite_db::kind::{Kind, Role};

    fn claim(kind: &str, nodes: &[u128]) -> Claim {
        Claim::new(
            NodeId::from_raw(1),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new(kind),
        )
        .with_endpoints(
            nodes
                .iter()
                .map(|node| Endpoint::new(Role::new("n"), NodeId::from_raw(*node)))
                .collect(),
        )
    }

    #[test]
    fn algebra_matches_an_independent_evaluator() {
        let samples = [
            claim("link", &[1, 2]),
            claim("place", &[1, 2, 3]),
            claim("member", &[]),
            rich_claim(),
        ];
        let selectors = sample_selectors();
        for claim in &samples {
            let fact = Fact::from_claim(claim);
            for selector in &selectors {
                assert_eq!(
                    selector.matches(claim),
                    fact.eval(selector),
                    "selector {selector:?}"
                );
                let doubled = Selector::All(vec![selector.clone(), selector.clone()]);
                assert_eq!(doubled.matches(claim), selector.matches(claim));
            }
        }
        let kind = Selector::Kind("link".into());
        let arity = Selector::ArityEq(2);
        let and = Selector::All(vec![kind.clone(), arity.clone()]);
        let demorgan = Selector::negate(and);
        let expanded = Selector::Any(vec![Selector::negate(kind), Selector::negate(arity)]);
        for claim in &samples {
            assert_eq!(demorgan.matches(claim), expanded.matches(claim));
        }
        assert_eq!(
            Selector::negate(Selector::True).class(),
            MonoClass::NeedsSeal
        );
        assert_eq!(Selector::Kind("link".into()).class(), MonoClass::Monotone);
    }

    fn sample_selectors() -> Vec<Selector> {
        vec![
            Selector::True,
            Selector::False,
            Selector::Kind("link".into()),
            Selector::KindIn(vec!["link".into(), "member".into()]),
            Selector::Scope(SpaceId(4)),
            Selector::TagPresent(TagId(7)),
            Selector::TagEq(TagId(7), 3),
            Selector::TagEq(TagId(7), 9),
            Selector::EndpointRole("tail".into()),
            Selector::EndpointPolarity(Polarity::Tail),
            Selector::Direction(Directionality::Directed),
            Selector::ArityEq(2),
            Selector::ArityAtLeast(1),
            Selector::negate(Selector::Kind("place".into())),
            Selector::All(vec![Selector::Kind("link".into()), Selector::ArityEq(2)]),
            Selector::Any(vec![Selector::Kind("member".into()), Selector::ArityEq(3)]),
        ]
    }

    fn rich_claim() -> Claim {
        use infinite_db::tags::TagSet;
        let mut tags = TagSet::new();
        tags.insert(TagId(7), 3);
        Claim::new(
            NodeId::from_raw(9),
            RevisionId::legacy(1),
            SpaceId(4),
            Kind::new("link"),
        )
        .with_directionality(Directionality::Directed)
        .with_tags(tags)
        .with_endpoints(vec![
            Endpoint::new(Role::new("tail"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
        ])
    }

    struct Fact {
        kind: String,
        arity: usize,
        scope: SpaceId,
        tags: Vec<(TagId, u64)>,
        roles: Vec<String>,
        polarities: Vec<Polarity>,
        direction: Directionality,
    }

    impl Fact {
        fn tag_value(&self, tag: TagId) -> Option<u64> {
            self.tags
                .iter()
                .find(|(id, _)| *id == tag)
                .map(|(_, value)| *value)
        }

        fn from_claim(claim: &Claim) -> Self {
            Self {
                kind: claim.kind().as_str().to_string(),
                arity: claim.endpoints().len(),
                scope: claim.scope(),
                tags: claim.tags().iter().collect(),
                roles: claim
                    .endpoints()
                    .iter()
                    .map(|end| end.role().as_str().to_string())
                    .collect(),
                polarities: claim.endpoints().iter().map(|end| end.polarity()).collect(),
                direction: claim.directionality(),
            }
        }

        fn eval(&self, selector: &Selector) -> bool {
            match selector {
                Selector::True => true,
                Selector::False => false,
                Selector::Kind(kind) => self.kind == *kind,
                Selector::KindIn(kinds) => kinds.contains(&self.kind),
                Selector::KindOutside(kinds) => kinds.iter().all(|kind| self.kind != *kind),
                Selector::ArityEq(n) => self.arity == *n,
                Selector::ArityAtLeast(n) => self.arity >= *n,
                Selector::All(parts) => parts.iter().all(|part| self.eval(part)),
                Selector::Any(parts) => parts.iter().any(|part| self.eval(part)),
                Selector::Not(inner) => !self.eval(inner),
                Selector::Scope(scope) => self.scope == *scope,
                Selector::TagPresent(tag) => self.tag_value(*tag).is_some(),
                Selector::TagEq(tag, value) => self.tag_value(*tag) == Some(*value),
                Selector::EndpointRole(role) => self.roles.iter().any(|have| have == role),
                Selector::EndpointPolarity(polarity) => self.polarities.contains(polarity),
                Selector::Direction(direction) => self.direction == *direction,
            }
        }
    }
}
