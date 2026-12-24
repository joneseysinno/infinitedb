//! One stored shape (D-SC1). Fields are private. Nothing here edits a claim in
//! place: a change is a new value, and a delete is a tombstone revision.

use std::sync::Arc;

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
    /// The revision of `node` this endpoint means, when it means one
    /// version and not whatever the node says now (CF10). Codec v3.
    /// Boxed: few endpoints have one, and every claim has endpoints.
    pin: Option<Box<RevisionId>>,
}

impl Endpoint {
    pub fn new(role: Role, node: NodeId) -> Self {
        Self {
            role,
            node,
            polarity: Polarity::Neutral,
            tags: TagSet::new(),
            pin: None,
        }
    }

    /// Point at one revision of the node: "approval of drawing rev 7", not
    /// whatever the drawing says now.
    pub fn with_pin(mut self, pin: Option<RevisionId>) -> Self {
        self.pin = pin.map(Box::new);
        self
    }

    pub fn pin(&self) -> Option<RevisionId> {
        self.pin.as_deref().copied()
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

/// How exactly a world instant is known (CF8). `Year` says "sometime in
/// that year": the milliseconds name the start of the span.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[non_exhaustive]
pub enum TimePrecision {
    #[default]
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Month,
    Year,
    Decade,
    Century,
    Millennium,
}

impl TimePrecision {
    pub fn to_byte(self) -> u8 {
        self as u8
    }

    pub fn from_byte(byte: u8) -> Option<Self> {
        use TimePrecision::*;
        [
            Millisecond,
            Second,
            Minute,
            Hour,
            Day,
            Month,
            Year,
            Decade,
            Century,
            Millennium,
        ]
        .get(usize::from(byte))
        .copied()
    }
}

/// A moment in the world: signed Unix milliseconds (about 292 million
/// years either side of 1970) and how exactly it is known (CF8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorldInstant {
    pub ms: i64,
    pub precision: TimePrecision,
}

impl WorldInstant {
    pub fn exact(ms: i64) -> Self {
        Self {
            ms,
            precision: TimePrecision::Millisecond,
        }
    }
}

/// When a claim holds in the world, in the general form: before 1970 and
/// at any precision (CF8). A span that [`WorldValidity`] can say exactly
/// is stored as one, so each claim has one spelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorldTime {
    pub from: Option<WorldInstant>,
    pub to: Option<WorldInstant>,
}

impl WorldTime {
    /// The same span as a [`WorldValidity`], if every bound is exact and
    /// not before 1970.
    pub fn as_validity(&self) -> Option<WorldValidity> {
        fn exact(instant: Option<WorldInstant>) -> Option<Option<u64>> {
            match instant {
                None => Some(None),
                Some(instant) if instant.precision == TimePrecision::Millisecond => {
                    u64::try_from(instant.ms).ok().map(Some)
                }
                Some(_) => None,
            }
        }
        Some(WorldValidity {
            from_ms: exact(self.from)?,
            to_ms: exact(self.to)?,
        })
    }
}

impl WorldValidity {
    /// The general form, if every bound fits a signed millisecond.
    pub fn as_world_time(&self) -> Option<WorldTime> {
        fn instant(ms: Option<u64>) -> Option<Option<WorldInstant>> {
            match ms {
                None => Some(None),
                Some(ms) => i64::try_from(ms)
                    .ok()
                    .map(|ms| Some(WorldInstant::exact(ms))),
            }
        }
        Some(WorldTime {
            from: instant(self.from_ms)?,
            to: instant(self.to_ms)?,
        })
    }
}

/// A signature over [`crate::signature::signing_bytes`] (CF11). Storage
/// keeps it and never refuses a claim over it; `Database::verify_signatures`
/// checks it. `scheme` names the algorithm (`"ed25519"`), `key` the
/// signer's public key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClaimSignature {
    pub scheme: String,
    pub key: Vec<u8>,
    pub signature: Vec<u8>,
}

/// Where an imported claim was first written (CF2): the writing
/// database's origin id and the stamp it had there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClaimOrigin {
    pub origin: u128,
    pub stamp: RevisionId,
}

/// A stored assertion. Construct it, encode it, or build a new revision.
/// There is no method that writes back into an existing value through `&mut self`
/// except the crate-private builder used by the codec.
///
/// A claim is shared: the value is one pointer, and a clone is a refcount
/// bump. The tail, the segments, the latest map, the feed, and every
/// snapshot hold the same body instead of a copy each. A builder or a new
/// revision copies the small body once; endpoints and payload stay shared.
#[derive(Clone, PartialEq, Eq)]
pub struct Claim(Arc<ClaimBody>);

impl std::fmt::Debug for Claim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ClaimBody {
    id: NodeId,
    revision: RevisionId,
    session: SessionId,
    scope: SpaceId,
    kind: Kind,
    directionality: Directionality,
    endpoints: Arc<[Endpoint]>,
    tags: TagSet,
    payload: Arc<[u8]>,
    /// `None` when nothing is stated. Boxed, like the end below: most
    /// claims have neither (D-050-83).
    provenance: Option<Box<Provenance>>,
    valid_to: Option<Box<RevisionId>>,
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
    /// Set only when `world` cannot say it (codec v3).
    world_time: Option<WorldTime>,
    signatures: Vec<ClaimSignature>,
    origin: Option<ClaimOrigin>,
    /// Non-critical extensions this build does not know, kept byte for
    /// byte so the claim relays unchanged (CF3).
    unknown: Vec<(u64, Arc<[u8]>)>,
}

impl AbsenceFields {
    fn is_default(&self) -> bool {
        *self == AbsenceFields::default()
    }
}

fn stated(provenance: Provenance) -> Option<Box<Provenance>> {
    (provenance != Provenance::default()).then(|| Box::new(provenance))
}

/// What a revision held by a claim is there for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RevisionUse {
    /// The claim's own revision.
    Own,
    /// It names a stored revision of this node.
    Of(NodeId),
    /// It is a point in the writer's order (`valid_to`, `as_of`), and need
    /// not be any claim's revision.
    Bound,
}

impl Claim {
    /// Heap bytes of a claim before its endpoints, payload and tags.
    pub(crate) const BODY_BYTES: usize = std::mem::size_of::<ClaimBody>() + 16;

    pub fn new(id: NodeId, revision: RevisionId, scope: SpaceId, kind: Kind) -> Self {
        Self(Arc::new(ClaimBody {
            id,
            revision,
            session: SessionId(revision.session()),
            scope,
            kind,
            directionality: Directionality::Undirected,
            endpoints: Arc::from([]),
            tags: TagSet::new(),
            payload: Arc::from([]),
            provenance: None,
            valid_to: None,
            tombstone: false,
            absence: None,
        }))
    }

    /// The body to edit. A builder owns its value, so this copies only when
    /// the claim is already shared.
    fn body(&mut self) -> &mut ClaimBody {
        Arc::make_mut(&mut self.0)
    }

    pub fn with_session(mut self, session: SessionId) -> Self {
        self.body().session = session;
        self
    }

    pub fn with_directionality(mut self, directionality: Directionality) -> Self {
        self.body().directionality = directionality;
        self
    }

    pub fn with_endpoints(mut self, endpoints: Vec<Endpoint>) -> Self {
        self.body().endpoints = Arc::from(endpoints);
        self
    }

    pub fn with_tags(mut self, tags: TagSet) -> Self {
        self.body().tags = tags;
        self
    }

    pub fn with_payload(mut self, payload: Vec<u8>) -> Self {
        self.body().payload = Arc::from(payload);
        self
    }

    pub fn with_provenance(mut self, provenance: Provenance) -> Self {
        self.body().provenance = stated(provenance);
        self
    }

    pub fn with_valid_to(mut self, valid_to: Option<RevisionId>) -> Self {
        self.body().valid_to = valid_to.map(Box::new);
        self
    }

    pub fn with_tombstone(mut self, tombstone: bool) -> Self {
        self.body().tombstone = tombstone;
        self
    }

    /// Bury this id: a tombstone with a headstone that says why.
    pub fn with_burial(mut self, reason: BurialReason, buries: Option<RevisionId>) -> Self {
        self.body().tombstone = true;
        self.edit_absence(|fields| fields.headstone = Some(Headstone { reason, buries }))
    }

    fn edit_absence(mut self, edit: impl FnOnce(&mut AbsenceFields)) -> Self {
        let body = self.body();
        let mut fields = body.absence.take().map(|boxed| *boxed).unwrap_or_default();
        edit(&mut fields);
        body.absence = (!fields.is_default()).then(|| Box::new(fields));
        self
    }

    fn fields(&self) -> Option<&AbsenceFields> {
        self.0.absence.as_deref()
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
        self.edit_absence(|fields| {
            fields.world = world;
            fields.world_time = None;
        })
    }

    /// World time in the general form (CF8). A span that a
    /// [`WorldValidity`] can say exactly is stored as one.
    pub fn with_world_time(self, world: Option<WorldTime>) -> Self {
        self.edit_absence(|fields| match world {
            None => {
                fields.world = None;
                fields.world_time = None;
            }
            Some(time) => match time.as_validity() {
                Some(validity) => {
                    fields.world = Some(validity);
                    fields.world_time = None;
                }
                None => {
                    fields.world = None;
                    fields.world_time = Some(time);
                }
            },
        })
    }

    /// Replace the signatures (CF11).
    pub fn with_signatures(self, signatures: Vec<ClaimSignature>) -> Self {
        self.edit_absence(|fields| fields.signatures = signatures)
    }

    /// Record where an imported claim was first written (CF2).
    pub fn with_origin(self, origin: Option<ClaimOrigin>) -> Self {
        self.edit_absence(|fields| fields.origin = origin)
    }

    /// Keep a non-critical extension this build does not know. Only the
    /// codec calls this.
    pub(crate) fn with_unknown_extensions(self, unknown: Vec<(u64, Arc<[u8]>)>) -> Self {
        self.edit_absence(|fields| fields.unknown = unknown)
    }

    /// A new revision of the same id. The receiver is not changed.
    pub fn at_revision(&self, revision: RevisionId) -> Self {
        let mut next = self.clone();
        let body = next.body();
        body.revision = revision;
        body.session = SessionId(revision.session());
        next
    }

    pub fn id(&self) -> NodeId {
        self.0.id
    }
    pub fn revision(&self) -> RevisionId {
        self.0.revision
    }
    pub fn session(&self) -> SessionId {
        self.0.session
    }
    pub fn scope(&self) -> SpaceId {
        self.0.scope
    }
    pub fn kind(&self) -> &Kind {
        &self.0.kind
    }
    pub fn directionality(&self) -> Directionality {
        self.0.directionality
    }
    pub fn endpoints(&self) -> &[Endpoint] {
        &self.0.endpoints
    }
    pub fn tags(&self) -> &TagSet {
        &self.0.tags
    }
    pub fn payload(&self) -> &[u8] {
        &self.0.payload
    }
    pub fn provenance(&self) -> &Provenance {
        const NONE: &Provenance = &Provenance {
            authoring: None,
            computation: None,
        };
        self.0.provenance.as_deref().unwrap_or(NONE)
    }
    pub fn valid_to(&self) -> Option<RevisionId> {
        self.0.valid_to.as_deref().copied()
    }
    pub fn tombstone(&self) -> bool {
        self.0.tombstone
    }
    pub fn headstone(&self) -> Option<&Headstone> {
        self.fields().and_then(|fields| fields.headstone.as_ref())
    }
    /// Why this tombstone buries its id. `None` when this is not a tombstone.
    pub fn burial_reason(&self) -> Option<&BurialReason> {
        if !self.0.tombstone {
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
    /// World time as Unix milliseconds from 1970. `None` also when the
    /// claim's world time needs the general form; see [`Self::world_time`].
    pub fn world_validity(&self) -> Option<WorldValidity> {
        self.fields().and_then(|fields| fields.world)
    }
    /// World time in the general form, whichever way it was written.
    pub fn world_time(&self) -> Option<WorldTime> {
        let fields = self.fields()?;
        fields
            .world_time
            .or_else(|| fields.world.and_then(|world| world.as_world_time()))
    }
    pub fn signatures(&self) -> &[ClaimSignature] {
        self.fields().map_or(&[], |fields| &fields.signatures)
    }
    pub fn origin(&self) -> Option<ClaimOrigin> {
        self.fields().and_then(|fields| fields.origin)
    }
    /// Non-critical extensions this build does not know, by type.
    pub fn unknown_extensions(&self) -> &[(u64, Arc<[u8]>)] {
        self.fields().map_or(&[], |fields| &fields.unknown)
    }
    /// When the claim stopped holding in the world, if it has ended.
    pub fn ended_at_ms(&self) -> Option<u64> {
        self.world_validity().and_then(|world| world.to_ms)
    }
    /// True when the codec must write at least the extended (version 2)
    /// form.
    pub fn has_absence_extension(&self) -> bool {
        self.0.absence.is_some()
    }

    /// True when only codec version 3 can hold this claim: general world
    /// time, endpoint pins, signatures, an origin, or an extension this
    /// build does not know (D-050-62).
    pub fn needs_v3(&self) -> bool {
        self.endpoints()
            .iter()
            .any(|endpoint| endpoint.pin.is_some())
            || self.fields().is_some_and(|fields| {
                fields.world_time.is_some()
                    || !fields.signatures.is_empty()
                    || fields.origin.is_some()
                    || !fields.unknown.is_empty()
            })
    }

    /// Every revision this claim holds, run through `map`: its own (and
    /// the session that goes with it), `valid_to`, provenance, the
    /// headstone, the exhumation and endpoint pins. The origin is left as
    /// it is. Replication re-stamps an imported claim with it (CF2).
    pub(crate) fn map_revisions<E>(
        self,
        mut map: impl FnMut(RevisionId) -> Result<RevisionId, E>,
    ) -> Result<Self, E> {
        self.map_revisions_by_use(|_, revision| map(revision))
    }

    /// [`Self::map_revisions`], also told what each revision is there for.
    pub(crate) fn map_revisions_by_use<E>(
        mut self,
        mut map: impl FnMut(RevisionUse, RevisionId) -> Result<RevisionId, E>,
    ) -> Result<Self, E> {
        let id = self.id();
        let revision = map(RevisionUse::Own, self.0.revision)?;
        let valid_to = self
            .valid_to()
            .map(|revision| map(RevisionUse::Bound, revision))
            .transpose()?;
        let mut provenance = self.provenance().clone();
        if let Some(authoring) = &mut provenance.authoring {
            authoring.as_of = map(RevisionUse::Bound, authoring.as_of)?;
        }
        if let Some(computation) = &mut provenance.computation {
            for pin in &mut computation.inputs {
                pin.revision = map(RevisionUse::Of(pin.node), pin.revision)?;
            }
        }
        let mut endpoints = self.0.endpoints.to_vec();
        for endpoint in &mut endpoints {
            let node = endpoint.node();
            endpoint.pin = endpoint
                .pin()
                .map(|pin| map(RevisionUse::Of(node), pin).map(Box::new))
                .transpose()?;
        }
        let headstone = match self.headstone().cloned() {
            Some(mut headstone) => {
                headstone.buries = headstone
                    .buries
                    .map(|buried| map(RevisionUse::Of(id), buried))
                    .transpose()?;
                Some(headstone)
            }
            None => None,
        };
        let exhumation = match self.exhumation().cloned() {
            Some(mut exhumation) => {
                exhumation.restores = map(RevisionUse::Of(id), exhumation.restores)?;
                Some(exhumation)
            }
            None => None,
        };
        {
            let body = self.body();
            body.revision = revision;
            if !revision.is_global_legacy() {
                body.session = SessionId(revision.session());
            }
            body.valid_to = valid_to.map(Box::new);
            body.provenance = stated(provenance);
        }
        Ok(self
            .with_endpoints(endpoints)
            .with_headstone(headstone)
            .with_exhumation(exhumation))
    }

    /// What residence keys on. Tag *values* are not part of it (INV-TAG-OPAQUE).
    pub fn residence_key(&self) -> (NodeId, RevisionId) {
        (self.0.id, self.0.revision)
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
