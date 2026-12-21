//! Named frame definitions. Assertion scope is unchanged from 0.4.1.
//!
//! A frame says which testimony is admitted and which arbiter layers are
//! consulted. It does not store a second copy of the claims.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::error_record::ERROR_SCOPE;
use crate::hlc::SessionId;
use crate::ids::{RevisionId, SpaceId};
use crate::judgment::ArbiterId;
use crate::provenance::FrameId;

use crate::branch::BranchId;

/// Kind of a claim that stores a [`FrameDefinition`]. Not a storage-reserved kind.
pub const KIND_FRAME: &str = "frame";

/// Which testimony streams a frame admits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssertionScope {
    /// Union of testimony from these scopes.
    Spaces(Vec<SpaceId>),
    /// Testimony written on these branches.
    Branches(Vec<BranchId>),
    /// Testimony authored by these sessions.
    Session(Vec<SessionId>),
    /// Union of several scopes.
    Union(Vec<AssertionScope>),
}

/// What an arbiter layer does to a resolved claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverlayPolicy {
    /// Drop claims this arbiter condemns.
    Suppress,
    /// Keep the claim and attach the matching judgments.
    Annotate,
    /// Keep only contested claims.
    SelectContested,
}

/// Optional verdict gate on an overlay layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VerdictFilter {
    #[default]
    Any,
    Pass,
    Fail,
    Conflict,
    Annotate,
}

/// One arbiter stream consulted while a frame resolves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JudgmentOverlayLayer {
    pub arbiter: ArbiterId,
    pub policy: OverlayPolicy,
    pub verdict_filter: VerdictFilter,
}

/// A named epistemic position. `id` is the provenance frame id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameDefinition {
    pub id: FrameId,
    pub name: String,
    pub assertion_scope: AssertionScope,
    pub judgment_overlay: Vec<JudgmentOverlayLayer>,
    pub default_as_of: Option<RevisionId>,
}

/// Request to register a frame. `id` may be explicit for provenance compatibility.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameRegisterRequest {
    pub id: Option<FrameId>,
    pub name: String,
    pub assertion_scope: AssertionScope,
    pub judgment_overlay: Vec<JudgmentOverlayLayer>,
    pub default_as_of: Option<RevisionId>,
}

/// One admission source produced by flattening a scope.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TestimonySource {
    pub space: SpaceId,
    pub branch: Option<BranchId>,
    /// When set, only claims whose revision session is listed are admitted.
    pub sessions: Option<Vec<SessionId>>,
}

/// What a caller must already have registered before a frame is accepted.
#[derive(Debug, Clone)]
pub struct FrameCheck<'a> {
    pub spaces: &'a BTreeSet<SpaceId>,
    pub branches: &'a BTreeSet<BranchId>,
    pub arbiters: &'a BTreeSet<ArbiterId>,
    pub sessions: &'a BTreeSet<SessionId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FrameValidationError {
    DuplicateName(String),
    DuplicateId(FrameId),
    SpaceNotRegistered(SpaceId),
    BranchNotFound(BranchId),
    ArbiterNotRegistered(ArbiterId),
    ReservedSpace(SpaceId),
    EmptyName,
    EmptyScope,
    SessionNotRegistered(SessionId),
}

impl std::fmt::Display for FrameValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FrameValidationError::DuplicateName(name) => {
                write!(f, "frame name already taken: {name}")
            }
            FrameValidationError::DuplicateId(id) => write!(f, "frame id {} already exists", id.0),
            FrameValidationError::SpaceNotRegistered(id) => {
                write!(f, "space {} not registered", id.0)
            }
            FrameValidationError::BranchNotFound(id) => write!(f, "branch {} not found", id.0),
            FrameValidationError::ArbiterNotRegistered(id) => {
                write!(f, "arbiter stream {} not registered", id.0)
            }
            FrameValidationError::ReservedSpace(id) => {
                write!(f, "reserved space {} cannot be testimony", id.0)
            }
            FrameValidationError::EmptyName => write!(f, "frame name cannot be empty"),
            FrameValidationError::EmptyScope => write!(f, "assertion scope cannot be empty"),
            FrameValidationError::SessionNotRegistered(id) => {
                write!(f, "session {} not registered", id.0)
            }
        }
    }
}

impl std::error::Error for FrameValidationError {}

/// A scope may hold testimony when it is not the error scope and not in the
/// reserved high range the 0.4 index spaces used.
pub fn is_testimony_space(space: SpaceId) -> bool {
    space != ERROR_SCOPE && space.0 < 0xA000_0000_0000_0000
}

pub fn record_admitted_by_source(record_session: u32, source: &TestimonySource) -> bool {
    source
        .sessions
        .as_ref()
        .is_none_or(|sessions| sessions.iter().any(|session| session.0 == record_session))
}

fn merge_session_filters(
    left: Option<HashSet<SessionId>>,
    right: Option<HashSet<SessionId>>,
) -> Option<HashSet<SessionId>> {
    match (left, right) {
        (None, _) | (_, None) => None,
        (Some(left), Some(right)) => Some(left.union(&right).copied().collect()),
    }
}

/// Flatten a scope and merge session filters that name the same space and branch.
pub fn merge_admission_specs(
    scope: &AssertionScope,
    testimony_space: SpaceId,
) -> Vec<TestimonySource> {
    let raw = flatten_assertion_scope(scope, testimony_space);
    let mut merged: BTreeMap<(u64, Option<u64>), Option<HashSet<SessionId>>> = BTreeMap::new();
    for source in raw {
        let key = (source.space.0, source.branch.map(|branch| branch.0));
        let sessions = source
            .sessions
            .map(|sessions| sessions.into_iter().collect());
        match merged.get_mut(&key) {
            Some(existing) => *existing = merge_session_filters(existing.clone(), sessions),
            None => {
                merged.insert(key, sessions);
            }
        }
    }
    merged
        .into_iter()
        .map(|((space, branch), sessions)| TestimonySource {
            space: SpaceId(space),
            branch: branch.map(BranchId),
            sessions: sessions.map(|set| {
                let mut sessions: Vec<_> = set.into_iter().collect();
                sessions.sort_by_key(|session| session.0);
                sessions
            }),
        })
        .collect()
}

pub fn flatten_assertion_scope(
    scope: &AssertionScope,
    testimony_space: SpaceId,
) -> Vec<TestimonySource> {
    match scope {
        AssertionScope::Spaces(spaces) => spaces
            .iter()
            .filter(|space| **space == testimony_space)
            .map(|_| TestimonySource {
                space: testimony_space,
                branch: None,
                sessions: None,
            })
            .collect(),
        AssertionScope::Branches(branches) => branches
            .iter()
            .map(|branch| TestimonySource {
                space: testimony_space,
                branch: Some(*branch),
                sessions: None,
            })
            .collect(),
        AssertionScope::Session(sessions) => {
            if sessions.is_empty() {
                Vec::new()
            } else {
                vec![TestimonySource {
                    space: testimony_space,
                    branch: None,
                    sessions: Some(sessions.clone()),
                }]
            }
        }
        AssertionScope::Union(parts) => parts
            .iter()
            .flat_map(|part| flatten_assertion_scope(part, testimony_space))
            .collect(),
    }
}

pub fn scope_is_empty(scope: &AssertionScope) -> bool {
    match scope {
        AssertionScope::Spaces(spaces) => spaces.is_empty(),
        AssertionScope::Branches(branches) => branches.is_empty(),
        AssertionScope::Session(sessions) => sessions.is_empty(),
        AssertionScope::Union(parts) => parts.is_empty() || parts.iter().all(scope_is_empty),
    }
}

pub fn validate_frame(
    definition: &FrameDefinition,
    check: &FrameCheck<'_>,
    names: &BTreeSet<String>,
    ids: &BTreeSet<FrameId>,
) -> Result<(), FrameValidationError> {
    if definition.name.trim().is_empty() {
        return Err(FrameValidationError::EmptyName);
    }
    if names.contains(&definition.name) {
        return Err(FrameValidationError::DuplicateName(definition.name.clone()));
    }
    if ids.contains(&definition.id) {
        return Err(FrameValidationError::DuplicateId(definition.id));
    }
    if scope_is_empty(&definition.assertion_scope) {
        return Err(FrameValidationError::EmptyScope);
    }
    validate_scope(&definition.assertion_scope, check)?;
    for layer in &definition.judgment_overlay {
        if !check.arbiters.contains(&layer.arbiter) {
            return Err(FrameValidationError::ArbiterNotRegistered(layer.arbiter));
        }
    }
    Ok(())
}

fn validate_scope(
    scope: &AssertionScope,
    check: &FrameCheck<'_>,
) -> Result<(), FrameValidationError> {
    match scope {
        AssertionScope::Spaces(spaces) => {
            for space in spaces {
                if !is_testimony_space(*space) {
                    return Err(FrameValidationError::ReservedSpace(*space));
                }
                if !check.spaces.contains(space) {
                    return Err(FrameValidationError::SpaceNotRegistered(*space));
                }
            }
        }
        AssertionScope::Branches(branches) => {
            for branch in branches {
                if !check.branches.contains(branch) {
                    return Err(FrameValidationError::BranchNotFound(*branch));
                }
            }
        }
        AssertionScope::Session(sessions) => {
            for session in sessions {
                if !check.sessions.contains(session) {
                    return Err(FrameValidationError::SessionNotRegistered(*session));
                }
            }
        }
        AssertionScope::Union(parts) => {
            for part in parts {
                validate_scope(part, check)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flatten_union_scope() {
        let scope = AssertionScope::Union(vec![
            AssertionScope::Spaces(vec![SpaceId(1)]),
            AssertionScope::Branches(vec![BranchId(2), BranchId(3)]),
        ]);
        let flat = flatten_assertion_scope(&scope, SpaceId(1));
        assert_eq!(flat.len(), 3);
        assert!(flat.iter().any(|source| source.branch.is_none()));
        assert_eq!(
            flat.iter().filter(|source| source.branch.is_some()).count(),
            2
        );
    }

    #[test]
    fn merge_session_union_combines_filters() {
        let scope = AssertionScope::Union(vec![
            AssertionScope::Session(vec![SessionId(1), SessionId(2)]),
            AssertionScope::Session(vec![SessionId(2), SessionId(3)]),
        ]);
        let merged = merge_admission_specs(&scope, SpaceId(10));
        assert_eq!(merged.len(), 1);
        assert_eq!(
            merged[0].sessions,
            Some(vec![SessionId(1), SessionId(2), SessionId(3)])
        );
    }

    #[test]
    fn merge_session_with_spaces_drops_filter() {
        let scope = AssertionScope::Union(vec![
            AssertionScope::Spaces(vec![SpaceId(10)]),
            AssertionScope::Session(vec![SessionId(1)]),
        ]);
        let merged = merge_admission_specs(&scope, SpaceId(10));
        assert_eq!(merged.len(), 1);
        assert!(merged[0].sessions.is_none());
    }

    #[test]
    fn empty_session_scope_is_rejected() {
        let definition = FrameDefinition {
            id: FrameId(1),
            name: "empty".into(),
            assertion_scope: AssertionScope::Session(vec![]),
            judgment_overlay: vec![],
            default_as_of: None,
        };
        let spaces = BTreeSet::new();
        let branches = BTreeSet::new();
        let arbiters = BTreeSet::new();
        let sessions = BTreeSet::new();
        let err = validate_frame(
            &definition,
            &FrameCheck {
                spaces: &spaces,
                branches: &branches,
                arbiters: &arbiters,
                sessions: &sessions,
            },
            &BTreeSet::new(),
            &BTreeSet::new(),
        );
        assert_eq!(err, Err(FrameValidationError::EmptyScope));
    }
}
