//! One stored shape (D-SC1). Fields are private. Nothing here edits a claim in
//! place: a change is a new value, and a delete is a tombstone revision.

use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Directionality, Kind, Polarity, Role};
use crate::provenance::Provenance;
use crate::tags::TagSet;

/// One end of a claim. The named node need not exist yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    role: Role,
    node: NodeId,
    polarity: Polarity,
    tags: TagSet,
}

impl Endpoint {
    pub fn new(role: Role, node: NodeId) -> Self {
        Self {
            role,
            node,
            polarity: Polarity::Neutral,
            tags: TagSet::new(),
        }
    }

    pub fn with_polarity(mut self, polarity: Polarity) -> Self {
        self.polarity = polarity;
        self
    }

    pub fn with_tags(mut self, tags: TagSet) -> Self {
        self.tags = tags;
        self
    }

    pub fn role(&self) -> &Role {
        &self.role
    }

    pub fn node(&self) -> NodeId {
        self.node
    }

    pub fn polarity(&self) -> Polarity {
        self.polarity
    }

    pub fn tags(&self) -> &TagSet {
        &self.tags
    }
}

/// Why a tombstone buries a claim: the headstone's inscription (D-050-40).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BurialReason {
    /// A tombstone written without a reason, including every tombstone
    /// written before headstones existed.
    Unstated,
    /// The buried claim should never have been recorded.
    RecordedInError,
    /// The author no longer vouches for the buried claim.
    Withdrawn,
    /// A better source replaced the buried claim.
    Superseded,
    /// Any other reason, in words.
    Other(String),
}

/// What a tombstone says about the claim it buries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Headstone {
    pub reason: BurialReason,
    /// The revision being buried, when the writer named it.
    pub buries: Option<RevisionId>,
}

/// A claim that restores a buried one. It names the revision it restores
/// and why. Restoring a claim buried as recorded in error must say why the
/// error call was wrong (D-050-40).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exhumation {
    pub restores: RevisionId,
    pub reason: String,
}

/// What the payload bytes mean (D-050-41).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum PayloadState {
    /// The bytes are the value. Zero bytes is a zero-length value.
    #[default]
    Value,
    /// Empty: the idea is declared and its value is still pending.
    Pending,
    /// Blank: answered, and the answer is nothing, on purpose.
    Blank,
}

/// When the claim holds in the world, in Unix milliseconds (D-050-42).
/// `to_ms` set means the claim has ended. Ledger time (revisions and
/// `valid_to`) says when the ledger vouched for it; this says when it was
/// true.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorldValidity {
    pub from_ms: Option<u64>,
    pub to_ms: Option<u64>,
}

/// A stored assertion. Construct it, encode it, or build a new revision.
/// There is no method that writes back into an existing value through `&mut self`
/// except the crate-private builder used by the codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    id: NodeId,
    revision: RevisionId,
    session: SessionId,
    scope: SpaceId,
    kind: Kind,
    directionality: Directionality,
    endpoints: Vec<Endpoint>,
    tags: TagSet,
    payload: Vec<u8>,
    provenance: Provenance,
    valid_to: Option<RevisionId>,
    tombstone: bool,
    /// Boxed and `None` when every absence field is at its default, so a
    /// plain claim stays the size it was.
    absence: Option<Box<AbsenceFields>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct AbsenceFields {
    headstone: Option<Headstone>,
    exhumation: Option<Exhumation>,
    payload_state: PayloadState,
    denied: bool,
    world: Option<WorldValidity>,
}

impl AbsenceFields {
    fn is_default(&self) -> bool {
        *self == AbsenceFields::default()
    }
}

impl Claim {
    pub fn new(id: NodeId, revision: RevisionId, scope: SpaceId, kind: Kind) -> Self {
        Self {
            id,
            revision,
            session: SessionId(revision.session()),
            scope,
            kind,
            directionality: Directionality::Undirected,
            endpoints: Vec::new(),
            tags: TagSet::new(),
            payload: Vec::new(),
            provenance: Provenance::default(),
            valid_to: None,
            tombstone: false,
            absence: None,
        }
    }

    pub fn with_session(mut self, session: SessionId) -> Self {
        self.session = session;
        self
    }

    pub fn with_directionality(mut self, directionality: Directionality) -> Self {
        self.directionality = directionality;
        self
    }

    pub fn with_endpoints(mut self, endpoints: Vec<Endpoint>) -> Self {
        self.endpoints = endpoints;
        self
    }

    pub fn with_tags(mut self, tags: TagSet) -> Self {
        self.tags = tags;
        self
    }

    pub fn with_payload(mut self, payload: Vec<u8>) -> Self {
        self.payload = payload;
        self
    }

    pub fn with_provenance(mut self, provenance: Provenance) -> Self {
        self.provenance = provenance;
        self
    }

    pub fn with_valid_to(mut self, valid_to: Option<RevisionId>) -> Self {
        self.valid_to = valid_to;
        self
    }

    pub fn with_tombstone(mut self, tombstone: bool) -> Self {
        self.tombstone = tombstone;
        self
    }

    /// Bury this id: a tombstone with a headstone that says why.
    pub fn with_burial(mut self, reason: BurialReason, buries: Option<RevisionId>) -> Self {
        self.tombstone = true;
        self.edit_absence(|fields| fields.headstone = Some(Headstone { reason, buries }))
    }

    fn edit_absence(mut self, edit: impl FnOnce(&mut AbsenceFields)) -> Self {
        let mut fields = self.absence.take().map(|boxed| *boxed).unwrap_or_default();
        edit(&mut fields);
        self.absence = (!fields.is_default()).then(|| Box::new(fields));
        self
    }

    fn fields(&self) -> Option<&AbsenceFields> {
        self.absence.as_deref()
    }

    /// The headstone alone. A headstone on a claim that is not a tombstone
    /// fails validation.
    pub fn with_headstone(self, headstone: Option<Headstone>) -> Self {
        self.edit_absence(|fields| fields.headstone = headstone)
    }

    /// Restore the buried revision `restores`, saying why.
    pub fn with_exhumation(self, exhumation: Option<Exhumation>) -> Self {
        self.edit_absence(|fields| fields.exhumation = exhumation)
    }

    pub fn with_payload_state(self, state: PayloadState) -> Self {
        self.edit_absence(|fields| fields.payload_state = state)
    }

    /// Mark the claim as a denial: it asserts that its subject has none.
    pub fn with_denied(self, denied: bool) -> Self {
        self.edit_absence(|fields| fields.denied = denied)
    }

    pub fn with_world_validity(self, world: Option<WorldValidity>) -> Self {
        self.edit_absence(|fields| fields.world = world)
    }

    /// A new revision of the same id. The receiver is not changed.
    pub fn at_revision(&self, revision: RevisionId) -> Self {
        let mut next = self.clone();
        next.revision = revision;
        next.session = SessionId(revision.session());
        next
    }

    pub fn id(&self) -> NodeId {
        self.id
    }
    pub fn revision(&self) -> RevisionId {
        self.revision
    }
    pub fn session(&self) -> SessionId {
        self.session
    }
    pub fn scope(&self) -> SpaceId {
        self.scope
    }
    pub fn kind(&self) -> &Kind {
        &self.kind
    }
    pub fn directionality(&self) -> Directionality {
        self.directionality
    }
    pub fn endpoints(&self) -> &[Endpoint] {
        &self.endpoints
    }
    pub fn tags(&self) -> &TagSet {
        &self.tags
    }
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
    pub fn provenance(&self) -> &Provenance {
        &self.provenance
    }
    pub fn valid_to(&self) -> Option<RevisionId> {
        self.valid_to
    }
    pub fn tombstone(&self) -> bool {
        self.tombstone
    }
    pub fn headstone(&self) -> Option<&Headstone> {
        self.fields().and_then(|fields| fields.headstone.as_ref())
    }
    /// Why this tombstone buries its id. `None` when this is not a tombstone.
    pub fn burial_reason(&self) -> Option<&BurialReason> {
        if !self.tombstone {
            return None;
        }
        Some(
            self.headstone()
                .map_or(&BurialReason::Unstated, |headstone| &headstone.reason),
        )
    }
    pub fn exhumation(&self) -> Option<&Exhumation> {
        self.fields().and_then(|fields| fields.exhumation.as_ref())
    }
    pub fn payload_state(&self) -> PayloadState {
        self.fields()
            .map_or(PayloadState::Value, |fields| fields.payload_state)
    }
    /// Empty: declared, value pending.
    pub fn is_pending(&self) -> bool {
        self.payload_state() == PayloadState::Pending
    }
    /// Blank: answered with nothing, on purpose.
    pub fn is_blank(&self) -> bool {
        self.payload_state() == PayloadState::Blank
    }
    pub fn denied(&self) -> bool {
        self.fields().is_some_and(|fields| fields.denied)
    }
    pub fn world_validity(&self) -> Option<WorldValidity> {
        self.fields().and_then(|fields| fields.world)
    }
    /// When the claim stopped holding in the world, if it has ended.
    pub fn ended_at_ms(&self) -> Option<u64> {
        self.world_validity().and_then(|world| world.to_ms)
    }
    /// True when the codec must write the extended (version 2) form.
    pub fn has_absence_extension(&self) -> bool {
        self.absence.is_some()
    }

    /// What residence keys on. Tag *values* are not part of it (INV-TAG-OPAQUE).
    pub fn residence_key(&self) -> (NodeId, RevisionId) {
        (self.id, self.revision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tags::{TagId, TagSet};

    #[test]
    fn a_new_revision_does_not_edit_the_stored_claim() {
        let original = Claim::new(
            NodeId::from_raw(1),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("member"),
        );
        let next = original.at_revision(RevisionId::legacy(2));
        assert_eq!(original.revision(), RevisionId::legacy(1));
        assert_eq!(next.revision(), RevisionId::legacy(2));
        assert_eq!(next.id(), original.id());
    }

    #[test]
    fn tag_values_do_not_change_the_residence_key() {
        let mut low = TagSet::new();
        low.insert(TagId(1), 1);
        let mut high = TagSet::new();
        high.insert(TagId(1), 99);
        high.insert(TagId(4), 7);
        let base = Claim::new(
            NodeId::from_raw(7),
            RevisionId::legacy(3),
            SpaceId(2),
            Kind::new("member"),
        );
        let a = base.clone().with_tags(low);
        let b = base.with_tags(high);
        assert_eq!(a.residence_key(), b.residence_key());
        assert_ne!(a.tags().encode(), b.tags().encode());
    }
}
