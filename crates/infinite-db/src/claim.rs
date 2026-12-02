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
