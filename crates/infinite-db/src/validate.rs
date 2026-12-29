//! Local write validation.
//!
//! The signature is the invariant: a claim and an immutable catalog snapshot.
//! No path walk, no registry scan, no existence check. Dangling endpoints are legal.

use crate::catalog::{CatalogSnapshot, ChartSpec};
use crate::claim::Claim;
use crate::ids::{NodeId, RevisionId};
use crate::kind::{Directionality, Polarity, SYSTEM_KIND_PREFIX, SystemKind};
use crate::kind_catalog::CatalogError;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ValidateError {
    EmptyKind,
    EmptyEndpointRole,
    /// No longer raised: a generic claim may have one endpoint (D-050-61).
    /// Kept so existing matches still compile.
    TooFewEndpoints,
    PolarityOnUndirectedEdge,
    DirectedEdgeMissingTail {
        tail_count: usize,
        head_count: usize,
    },
    DirectedEdgeMissingHead {
        tail_count: usize,
        head_count: usize,
    },
    InvalidValidityWindow {
        valid_from: RevisionId,
        valid_to: RevisionId,
    },
    ChartShape,
    ChartMalformed,
    /// An `index_recipe` claim whose payload is not a recipe (D-050-56).
    IndexRecipeMalformed(crate::index_recipe::RecipeError),
    PlaceShape,
    PlaceKeyWithoutChart {
        container: NodeId,
    },
    PlaceLaneMismatch {
        expected: usize,
        found: u16,
    },
    JudgmentShape,
    JudgmentVerdictEmpty,
    /// A headstone on a claim that is not a tombstone.
    HeadstoneWithoutTombstone,
    /// A tombstone cannot also restore a claim.
    ExhumationOnTombstone,
    /// An exhumation must say why it restores the claim.
    ExhumationReasonEmpty,
    /// `BurialReason::Other` must say something.
    BurialReasonEmpty,
    /// A pending (empty) or blank claim carries no payload bytes.
    PayloadStateWithBytes,
    /// A tombstone has no body to deny, and a denial has no pending value.
    DeniedShape,
    /// World validity ends before it starts.
    InvalidWorldValidity {
        from_ms: u64,
        to_ms: u64,
    },
    Computation(crate::computation::ComputationValidationError),
    Kind(CatalogError),
    /// `session` names a different writer than the revision stamp does
    /// (CF4). Only a legacy global-stream revision may carry another session.
    SessionMismatch {
        session: u32,
        revision_session: u32,
    },
    /// A length is past what the format may hold (CF6). `field` names it.
    TooLarge {
        field: &'static str,
        len: usize,
        max: usize,
    },
    /// The claim is stamped so far ahead that no later stamp would fit the
    /// format (D-050-97).
    StampTooFarAhead {
        physical_ms: u64,
    },
    /// A kind or role is not in Unicode NFC, or has leading or trailing
    /// whitespace, so it would not compare equal to the same word typed
    /// elsewhere (CF7).
    LabelNotNormalized {
        label: String,
    },
    /// A kind in the reserved `idb:` namespace that this build does not
    /// know (CF5). User kinds may not start with `idb:`.
    ReservedKind {
        kind: String,
    },
    /// An `idb:kind_definition` claim whose payload is not a definition
    /// (CF9).
    KindDefinitionMalformed(crate::kind_definition::KindDefinitionError),
    /// An `idb:commit_note` claim of the wrong shape, and what is wrong.
    CommitNoteMalformed(&'static str),
    /// General world time ends before it starts (CF8).
    InvalidWorldTime {
        from_ms: i64,
        to_ms: i64,
    },
}

/// Most signatures one claim may carry, and the largest key or signature.
pub const MAX_SIGNATURES: usize = 64;
pub const MAX_SIGNATURE_BYTES: usize = 64 * 1024;

/// Largest payload a claim may carry: 1 GiB. A whole encoded claim must fit
/// a `u32` length in blocks, the WAL and the wire (CF6).
pub const MAX_PAYLOAD_BYTES: usize = 1 << 30;
/// Largest kind or role, in bytes.
pub const MAX_LABEL_BYTES: usize = 64 * 1024;
/// Largest free-text reason (burial or exhumation), in bytes.
pub const MAX_REASON_BYTES: usize = 1 << 20;
/// Most endpoints one claim may name.
pub const MAX_ENDPOINTS: usize = 1 << 20;
/// Most computation input pins one claim may carry.
pub const MAX_INPUT_PINS: usize = 1 << 20;

/// The latest time a claim may be stamped with, in the year 6429. Clocks
/// stamp above every claim the database holds (D-050-75), and a stamp has 48
/// bits for the time. One claim near the end of them would leave the next
/// ones none.
pub const MAX_STAMP_MS: u64 = 1 << 47;

/// The checks every stored claim must pass, wherever it came from: lengths
/// that fit the format and one writer identity (CF4, CF6). `validate_claim`
/// runs them, and so does `merge_claims`, which skips the rest because
/// imported claims were validated where they were written.
pub fn check_envelope(claim: &Claim) -> Result<(), ValidateError> {
    let revision_session = claim.revision().session();
    if !claim.revision().is_global_legacy() && claim.session().0 != revision_session {
        return Err(ValidateError::SessionMismatch {
            session: claim.session().0,
            revision_session,
        });
    }
    let physical_ms = claim.revision().stamp().physical_ms;
    if physical_ms > MAX_STAMP_MS {
        return Err(ValidateError::StampTooFarAhead { physical_ms });
    }
    let limit = |field: &'static str, len: usize, max: usize| {
        if len > max {
            Err(ValidateError::TooLarge { field, len, max })
        } else {
            Ok(())
        }
    };
    limit("payload", claim.payload().len(), MAX_PAYLOAD_BYTES)?;
    limit("kind", claim.kind().as_str().len(), MAX_LABEL_BYTES)?;
    limit("endpoints", claim.endpoints().len(), MAX_ENDPOINTS)?;
    for endpoint in claim.endpoints() {
        limit("role", endpoint.role().as_str().len(), MAX_LABEL_BYTES)?;
    }
    if let Some(computation) = &claim.provenance().computation {
        limit("input pins", computation.inputs.len(), MAX_INPUT_PINS)?;
    }
    if let Some(crate::claim::Headstone {
        reason: crate::claim::BurialReason::Other(text),
        ..
    }) = claim.headstone()
    {
        limit("burial reason", text.len(), MAX_REASON_BYTES)?;
    }
    if let Some(exhumation) = claim.exhumation() {
        limit(
            "exhumation reason",
            exhumation.reason.len(),
            MAX_REASON_BYTES,
        )?;
    }
    limit("signatures", claim.signatures().len(), MAX_SIGNATURES)?;
    for signature in claim.signatures() {
        limit("signature scheme", signature.scheme.len(), MAX_LABEL_BYTES)?;
        limit("signature key", signature.key.len(), MAX_SIGNATURE_BYTES)?;
        limit("signature", signature.signature.len(), MAX_SIGNATURE_BYTES)?;
    }
    let unknown: usize = claim
        .unknown_extensions()
        .iter()
        .map(|(_, bytes)| bytes.len())
        .sum();
    limit("unknown extensions", unknown, MAX_PAYLOAD_BYTES)?;
    Ok(())
}

/// A label compares equal to the same word typed anywhere only in NFC and
/// without surrounding whitespace (CF7).
fn check_label(label: &str) -> Result<(), ValidateError> {
    use unicode_normalization::{IsNormalized, is_nfc_quick};
    let trimmed = label.trim();
    let normal = match is_nfc_quick(label.chars()) {
        IsNormalized::Yes => true,
        IsNormalized::No => false,
        IsNormalized::Maybe => unicode_normalization::is_nfc(label),
    };
    if trimmed.len() != label.len() || !normal {
        return Err(ValidateError::LabelNotNormalized {
            label: label.to_string(),
        });
    }
    Ok(())
}

impl std::fmt::Display for ValidateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for ValidateError {}

/// Validate `claim` using only `catalog`.
pub fn validate_claim(claim: &Claim, catalog: &CatalogSnapshot) -> Result<(), ValidateError> {
    if claim.kind().as_str().trim().is_empty() {
        return Err(ValidateError::EmptyKind);
    }
    if claim
        .endpoints()
        .iter()
        .any(|ep| ep.role().as_str().trim().is_empty())
    {
        return Err(ValidateError::EmptyEndpointRole);
    }
    check_envelope(claim)?;
    check_label(claim.kind().as_str())?;
    for endpoint in claim.endpoints() {
        check_label(endpoint.role().as_str())?;
    }
    if let Some(valid_to) = claim.valid_to() {
        if valid_to < claim.revision() {
            return Err(ValidateError::InvalidValidityWindow {
                valid_from: claim.revision(),
                valid_to,
            });
        }
    }
    validate_absence(claim)?;
    if let Some(computation) = &claim.provenance().computation {
        computation
            .validate_local()
            .map_err(ValidateError::Computation)?;
    }
    catalog
        .kinds
        .validate_edge_directionality(claim.kind().as_str(), claim.directionality())
        .map_err(ValidateError::Kind)?;

    let kind = claim.kind().as_str();
    match catalog.kind_names.of(kind) {
        Some(SystemKind::Chart) => validate_chart(claim),
        Some(SystemKind::Place) => validate_place(claim, catalog),
        Some(SystemKind::Judgment) => validate_judgment(claim),
        Some(SystemKind::IndexRecipe) if !claim.tombstone() => {
            crate::index_recipe::IndexRecipe::decode(claim.payload())
                .map(|_| ())
                .map_err(ValidateError::IndexRecipeMalformed)
        }
        Some(SystemKind::KindDefinition) if !claim.tombstone() => {
            crate::kind_definition::KindDefinitionClaim::decode(claim.payload())
                .map(|_| ())
                .map_err(ValidateError::KindDefinitionMalformed)
        }
        Some(SystemKind::CommitNote) if !claim.tombstone() => {
            crate::commit_note::validate(claim)?;
            validate_generic(claim)
        }
        None if kind.starts_with(SYSTEM_KIND_PREFIX) => Err(ValidateError::ReservedKind {
            kind: kind.to_string(),
        }),
        _ => validate_generic(claim),
    }
}

/// Absence fields (D-050-40 to D-050-42). Local, like every other check.
fn validate_absence(claim: &Claim) -> Result<(), ValidateError> {
    use crate::claim::{BurialReason, PayloadState};
    if let Some(headstone) = claim.headstone() {
        if !claim.tombstone() {
            return Err(ValidateError::HeadstoneWithoutTombstone);
        }
        if let BurialReason::Other(text) = &headstone.reason {
            if text.trim().is_empty() {
                return Err(ValidateError::BurialReasonEmpty);
            }
        }
    }
    if let Some(exhumation) = claim.exhumation() {
        if claim.tombstone() {
            return Err(ValidateError::ExhumationOnTombstone);
        }
        if exhumation.reason.trim().is_empty() {
            return Err(ValidateError::ExhumationReasonEmpty);
        }
    }
    if claim.payload_state() != PayloadState::Value && !claim.payload().is_empty() {
        return Err(ValidateError::PayloadStateWithBytes);
    }
    if claim.denied() && (claim.tombstone() || claim.is_pending()) {
        return Err(ValidateError::DeniedShape);
    }
    if let Some(world) = claim.world_validity() {
        if let (Some(from_ms), Some(to_ms)) = (world.from_ms, world.to_ms) {
            if to_ms < from_ms {
                return Err(ValidateError::InvalidWorldValidity { from_ms, to_ms });
            }
        }
    } else if let Some(world) = claim.world_time() {
        if let (Some(from), Some(to)) = (world.from, world.to) {
            if to.ms < from.ms {
                return Err(ValidateError::InvalidWorldTime {
                    from_ms: from.ms,
                    to_ms: to.ms,
                });
            }
        }
    }
    Ok(())
}

/// Any number of endpoints (CF10, D-050-61): none is a content record, one
/// is a statement about one node (`wall 5 is red`), two or more an edge or
/// hyperedge. A directed claim still needs a tail and a head, so it has at
/// least two. The same node may appear under several roles, or twice under
/// one: each endpoint is its own incidence.
fn validate_generic(claim: &Claim) -> Result<(), ValidateError> {
    if claim.endpoints().is_empty() {
        return Ok(());
    }
    polarity_matrix(claim)
}

fn polarity_matrix(claim: &Claim) -> Result<(), ValidateError> {
    let tails = claim
        .endpoints()
        .iter()
        .filter(|ep| ep.polarity() == Polarity::Tail)
        .count();
    let heads = claim
        .endpoints()
        .iter()
        .filter(|ep| ep.polarity() == Polarity::Head)
        .count();
    match claim.directionality() {
        Directionality::Undirected => {
            if tails > 0 || heads > 0 {
                return Err(ValidateError::PolarityOnUndirectedEdge);
            }
            Ok(())
        }
        Directionality::Directed => {
            if tails == 0 {
                return Err(ValidateError::DirectedEdgeMissingTail {
                    tail_count: tails,
                    head_count: heads,
                });
            }
            if heads == 0 {
                return Err(ValidateError::DirectedEdgeMissingHead {
                    tail_count: tails,
                    head_count: heads,
                });
            }
            Ok(())
        }
    }
}

fn validate_chart(claim: &Claim) -> Result<(), ValidateError> {
    if claim.endpoints().len() != 1 {
        return Err(ValidateError::ChartShape);
    }
    match ChartSpec::decode(claim.payload()) {
        Some(spec) if spec.well_formed() => Ok(()),
        _ => Err(ValidateError::ChartMalformed),
    }
}

fn validate_place(claim: &Claim, catalog: &CatalogSnapshot) -> Result<(), ValidateError> {
    let tails: Vec<_> = claim
        .endpoints()
        .iter()
        .filter(|ep| ep.polarity() == Polarity::Tail)
        .collect();
    let heads = claim
        .endpoints()
        .iter()
        .filter(|ep| ep.polarity() == Polarity::Head)
        .count();
    if tails.len() != 1 || heads != 1 || claim.endpoints().len() != 2 {
        return Err(ValidateError::PlaceShape);
    }
    if claim.directionality() != Directionality::Directed {
        return Err(ValidateError::PlaceShape);
    }
    let Some(lanes) = decode_place_lanes(claim.payload()) else {
        return Err(ValidateError::PlaceShape);
    };
    if let Some(lanes) = lanes {
        let container = tails[0].node();
        let Some(spec) = catalog.charts.get(&container) else {
            return Err(ValidateError::PlaceKeyWithoutChart { container });
        };
        if usize::from(lanes) != spec.lane_count() {
            return Err(ValidateError::PlaceLaneMismatch {
                expected: spec.lane_count(),
                found: lanes,
            });
        }
    }
    Ok(())
}

fn validate_judgment(claim: &Claim) -> Result<(), ValidateError> {
    if claim.endpoints().len() != 1 {
        return Err(ValidateError::JudgmentShape);
    }
    match decode_judgment_verdict(claim.payload()) {
        Some(verdict) if !verdict.is_empty() => Ok(()),
        Some(_) => Err(ValidateError::JudgmentVerdictEmpty),
        None => Err(ValidateError::JudgmentShape),
    }
}

/// `None` payload means the place carries no vector key.
/// `Some(lanes)` means it does. `Err` is a malformed header, returned as `None`
/// from this helper so the caller maps it to `PlaceShape`.
pub fn decode_place_lanes(payload: &[u8]) -> Option<Option<u16>> {
    match payload.first().copied() {
        None | Some(0) if payload.len() <= 1 => Some(None),
        Some(1) if payload.len() >= 3 => Some(Some(u16::from_le_bytes([payload[1], payload[2]]))),
        _ => None,
    }
}

pub fn encode_place_lanes(lanes: Option<u16>) -> Vec<u8> {
    match lanes {
        None => vec![0],
        Some(n) => {
            let mut out = vec![1];
            out.extend_from_slice(&n.to_le_bytes());
            out
        }
    }
}

/// Judgment payload: u32 length, utf-8 verdict, then the subject revision `u128`.
pub fn encode_judgment(verdict: &str, subject_revision: RevisionId) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(verdict.len() as u32).to_le_bytes());
    out.extend_from_slice(verdict.as_bytes());
    out.extend_from_slice(&subject_revision.stamp().pack().to_le_bytes());
    out
}

pub fn decode_judgment_verdict(payload: &[u8]) -> Option<&str> {
    if payload.len() < 4 {
        return None;
    }
    let len = u32::from_le_bytes(payload[0..4].try_into().ok()?) as usize;
    let rest = payload.get(4..)?;
    if rest.len() < len + 16 {
        return None;
    }
    std::str::from_utf8(&rest[..len]).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::ScopeCatalog;
    use crate::claim::Endpoint;
    use crate::ids::{NodeId, RevisionId, SpaceId};
    use crate::kind::{Directionality, KIND_CHART, KIND_PLACE, Kind, Polarity, Role};

    fn content() -> Claim {
        Claim::new(
            NodeId::from_raw(1),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    #[test]
    fn absence_fields_are_checked_locally() {
        use crate::claim::{BurialReason, Exhumation, Headstone, PayloadState, WorldValidity};
        let catalog = ScopeCatalog::new().snapshot();
        let check = |claim: Claim| validate_claim(&claim, &catalog);
        check(content().with_burial(BurialReason::RecordedInError, None)).unwrap();
        assert_eq!(
            check(content().with_headstone(Some(Headstone {
                reason: BurialReason::Withdrawn,
                buries: None,
            }))),
            Err(ValidateError::HeadstoneWithoutTombstone)
        );
        assert_eq!(
            check(content().with_burial(BurialReason::Other(" ".into()), None)),
            Err(ValidateError::BurialReasonEmpty)
        );
        let exhumation = |reason: &str| {
            Some(Exhumation {
                restores: RevisionId::legacy(1),
                reason: reason.into(),
            })
        };
        check(content().with_exhumation(exhumation("the error call was wrong"))).unwrap();
        assert_eq!(
            check(content().with_exhumation(exhumation(""))),
            Err(ValidateError::ExhumationReasonEmpty)
        );
        assert_eq!(
            check(
                content()
                    .with_tombstone(true)
                    .with_exhumation(exhumation("x"))
            ),
            Err(ValidateError::ExhumationOnTombstone)
        );
        check(content().with_payload_state(PayloadState::Pending)).unwrap();
        assert_eq!(
            check(
                content()
                    .with_payload(vec![1])
                    .with_payload_state(PayloadState::Blank)
            ),
            Err(ValidateError::PayloadStateWithBytes)
        );
        check(content().with_denied(true)).unwrap();
        assert_eq!(
            check(content().with_denied(true).with_tombstone(true)),
            Err(ValidateError::DeniedShape)
        );
        assert_eq!(
            check(content().with_world_validity(Some(WorldValidity {
                from_ms: Some(10),
                to_ms: Some(5),
            }))),
            Err(ValidateError::InvalidWorldValidity {
                from_ms: 10,
                to_ms: 5
            })
        );
    }

    #[test]
    fn dangling_endpoints_are_accepted() {
        let missing = NodeId::from_raw(0xdead);
        let claim = content()
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("tail"), missing).with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("head"), NodeId::from_raw(2)).with_polarity(Polarity::Head),
            ]);
        let catalog = ScopeCatalog::new().snapshot();
        validate_claim(&claim, &catalog).unwrap();
    }

    #[test]
    fn directed_edge_missing_tail_is_rejected() {
        let claim = content()
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("h"), NodeId::from_raw(1)).with_polarity(Polarity::Head),
                Endpoint::new(Role::new("h2"), NodeId::from_raw(2)).with_polarity(Polarity::Head),
            ]);
        let err = validate_claim(&claim, &ScopeCatalog::new().snapshot()).unwrap_err();
        assert!(matches!(err, ValidateError::DirectedEdgeMissingTail { .. }));
    }

    #[test]
    fn polarity_on_an_undirected_edge_is_rejected() {
        let claim = content().with_endpoints(vec![
            Endpoint::new(Role::new("a"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("b"), NodeId::from_raw(2)).with_polarity(Polarity::Neutral),
        ]);
        let err = validate_claim(&claim, &ScopeCatalog::new().snapshot()).unwrap_err();
        assert_eq!(err, ValidateError::PolarityOnUndirectedEdge);
    }

    #[test]
    fn chart_requires_one_endpoint_and_a_well_formed_spec() {
        let spec = ChartSpec {
            axes: vec![crate::catalog::AxisSpec { max_bits: 8 }],
        };
        let claim = Claim::new(
            NodeId::from_raw(9),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new(KIND_CHART),
        )
        .with_endpoints(vec![Endpoint::new(Role::new("node"), NodeId::from_raw(9))])
        .with_payload(spec.encode());
        validate_claim(&claim, &ScopeCatalog::new().snapshot()).unwrap();
    }

    #[test]
    fn place_key_lane_count_must_match_the_container_chart() {
        let container = NodeId::from_raw(4);
        let spec = ChartSpec {
            axes: vec![
                crate::catalog::AxisSpec { max_bits: 8 },
                crate::catalog::AxisSpec { max_bits: 8 },
            ],
        };
        let catalog = ScopeCatalog::new();
        catalog.admit_chart(container, spec).unwrap();
        let good = Claim::new(
            NodeId::from_raw(5),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new(KIND_PLACE),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("container"), container).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("child"), NodeId::from_raw(6)).with_polarity(Polarity::Head),
        ])
        .with_payload(encode_place_lanes(Some(2)));
        validate_claim(&good, &catalog.snapshot()).unwrap();
        let bad = good.with_payload(encode_place_lanes(Some(1)));
        assert!(matches!(
            validate_claim(&bad, &catalog.snapshot()),
            Err(ValidateError::PlaceLaneMismatch { .. })
        ));
    }
}
