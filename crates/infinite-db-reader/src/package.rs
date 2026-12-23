//! A part of the graph, closed for travel (D-R18).
//!
//! [`package`] walks from its roots over the relationships a
//! [`PackageProfile`] names and no others. What it did not follow it lists:
//! every end in the package that points at something outside is an
//! [`OpenEnd`], for the importer to bind to something of its own. Nothing
//! leaves by accident, because a relationship the profile does not name is
//! not in the package.
//!
//! Claim bodies are opaque to the reader (D-R16). An id or a name an
//! application writes inside a payload travels with it unseen.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use infinite_db::claim::{Claim, Endpoint};
use infinite_db::kind::{Kind, Role};
use infinite_db::sealed_cut::SealedCut;
use infinite_db::{InfiniteDb, NodeId, ReadView, RevisionId, SpaceId};

use crate::ReaderError;
use crate::select::Selector;
use crate::standing::Step;

/// Which relationships travel with a node.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PackageProfile {
    /// Relationships that travel together with what their `to` ends name.
    pub follow: Vec<Step>,
    /// Relationships that travel, but whose `to` ends stay behind and are
    /// open, unless the walk reaches them some other way.
    pub carry: Vec<Step>,
    /// Roles whose open ends the importer has to bind.
    pub required: BTreeSet<String>,
}

/// Where a packaged claim points outside the package.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum OpenAt {
    /// An endpoint with this role.
    End(String),
    /// An input its provenance says it was computed from.
    Input,
}

/// One reference from the package to something outside.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenEnd {
    /// The packaged claim that points outside.
    pub claim: NodeId,
    /// Where in the claim.
    pub at: OpenAt,
    /// What it points at.
    pub node: NodeId,
    /// The revision it points at, if it names one.
    pub revision: Option<RevisionId>,
    /// Whether [`Package::bind`] refuses to leave it unbound.
    pub required: bool,
}

/// Claims that travel together, and what they leave open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Package {
    /// The latest claim of each packaged node and relationship, and every
    /// older revision of one that a packaged claim pins. Id, then revision
    /// order, as `Database::export_batch` takes them.
    pub claims: Vec<Claim>,
    /// References to the outside, by claim.
    pub open: Vec<OpenEnd>,
}

/// How [`Package::bind`] writes a binding down.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    /// Kind of the binding claims.
    pub kind: String,
    /// Scope they are written in.
    pub scope: SpaceId,
    /// Role of the end that names the outside node.
    pub open_role: String,
    /// Role of the end that names the importer's own.
    pub bound_role: String,
}

/// Gather `roots`, everything `profile` follows from them, and the
/// relationships in between, as `cut` has them.
///
/// Fails with [`ReaderError::Missing`] when a root has no live claim. The
/// kinds the profile names must be reverse-indexed.
pub fn package(
    db: &InfiniteDb,
    roots: &[NodeId],
    profile: &PackageProfile,
    cut: &SealedCut,
) -> Result<Package, ReaderError> {
    let view = ReadView::Sealed(cut);
    let mut inside: BTreeMap<NodeId, Claim> = BTreeMap::new();
    let mut frontier = Vec::new();
    for root in roots {
        let claim = db
            .fetch_latest(*root, view)
            .ok_or(ReaderError::Missing(*root))?;
        if inside.insert(*root, claim).is_none() {
            frontier.push(*root);
        }
    }
    let steps = profile.follow.iter().map(|step| (step, true));
    let steps: Vec<_> = steps
        .chain(profile.carry.iter().map(|step| (step, false)))
        .collect();
    while let Some(node) = frontier.pop() {
        for (step, follow) in &steps {
            for edge in edges_from(db, node, step, view)? {
                if *follow {
                    for end in ends(&edge, &step.to) {
                        if inside.contains_key(&end.node()) {
                            continue;
                        }
                        // One never written, or buried, stays an open end.
                        if let Some(claim) = db.fetch_latest(end.node(), view) {
                            inside.insert(end.node(), claim);
                            frontier.push(end.node());
                        }
                    }
                }
                // A relationship can itself have relationships.
                if let Entry::Vacant(place) = inside.entry(edge.id()) {
                    frontier.push(edge.id());
                    place.insert(edge);
                }
            }
        }
    }
    close(db, inside, profile, view)
}

/// Add the revisions packaged claims pin, and list what points outside.
fn close(
    db: &InfiniteDb,
    inside: BTreeMap<NodeId, Claim>,
    profile: &PackageProfile,
    view: ReadView<'_>,
) -> Result<Package, ReaderError> {
    let mut claims: BTreeMap<(NodeId, RevisionId), Claim> = BTreeMap::new();
    let mut open = Vec::new();
    let mut waiting: Vec<Claim> = inside.values().cloned().collect();
    while let Some(claim) = waiting.pop() {
        if claims.contains_key(&(claim.id(), claim.revision())) {
            continue;
        }
        let ends = claim.endpoints().iter().map(|end| {
            let role = end.role().as_str().to_string();
            (OpenAt::End(role), end.node(), end.pin())
        });
        let computation = claim.provenance().computation.as_ref();
        let inputs = computation
            .into_iter()
            .flat_map(|computation| &computation.inputs)
            .map(|pin| (OpenAt::Input, pin.node, Some(pin.revision)));
        for (at, node, revision) in ends.chain(inputs) {
            let target = match (inside.get(&node), revision) {
                (None, _) => None,
                (Some(latest), None) => Some(latest.clone()),
                (Some(latest), Some(pin)) if latest.revision() == pin => Some(latest.clone()),
                (Some(_), Some(pin)) => db
                    .fetch(node, view)
                    .into_iter()
                    .find(|claim| claim.revision() == pin),
            };
            match target {
                Some(target) => waiting.push(target),
                None => {
                    let required =
                        matches!(&at, OpenAt::End(role) if profile.required.contains(role));
                    open.push(OpenEnd {
                        claim: claim.id(),
                        at,
                        node,
                        revision,
                        required,
                    });
                }
            }
        }
        claims.insert((claim.id(), claim.revision()), claim);
    }
    open.sort_by_key(|end| (end.claim, end.node));
    open.dedup();
    Ok(Package {
        claims: claims.into_values().collect(),
        open,
    })
}

impl Package {
    /// Say what the outside nodes stand for at the importer: outside node to
    /// the importer's own. Returns one claim per outside node bound, to
    /// commit after `Database::import_batch` has taken [`Self::claims`].
    ///
    /// The packaged claims stay as they are, so their signatures and origin
    /// still hold. A reader follows the binding from the outside id.
    ///
    /// Fails with [`ReaderError::Unbound`] and the ends concerned when a
    /// required one is left out. `fresh` gives each binding claim its id.
    pub fn bind(
        &self,
        bound: &BTreeMap<NodeId, NodeId>,
        binding: &Binding,
        mut fresh: impl FnMut() -> NodeId,
    ) -> Result<Vec<Claim>, ReaderError> {
        let unbound: Vec<OpenEnd> = self
            .open
            .iter()
            .filter(|end| end.required && !bound.contains_key(&end.node))
            .cloned()
            .collect();
        if !unbound.is_empty() {
            return Err(ReaderError::Unbound(unbound));
        }
        let outside: BTreeSet<NodeId> = self.open.iter().map(|end| end.node).collect();
        Ok(outside
            .into_iter()
            .filter_map(|node| Some((node, *bound.get(&node)?)))
            .map(|(node, own)| {
                Claim::new(
                    fresh(),
                    RevisionId::ZERO,
                    binding.scope,
                    Kind::new(binding.kind.as_str()),
                )
                .with_endpoints(vec![
                    Endpoint::new(Role::new(binding.open_role.as_str()), node),
                    Endpoint::new(Role::new(binding.bound_role.as_str()), own),
                ])
            })
            .collect())
    }
}

fn ends<'a>(edge: &'a Claim, role: &'a str) -> impl Iterator<Item = &'a Endpoint> {
    edge.endpoints()
        .iter()
        .filter(move |end| end.role().as_str() == role)
}

/// Live relationships of `step` with `node` at a `from` end, in id order.
fn edges_from(
    db: &InfiniteDb,
    node: NodeId,
    step: &Step,
    view: ReadView<'_>,
) -> Result<Vec<Claim>, ReaderError> {
    let mut rows = Vec::new();
    match kinds_of(&step.edge) {
        Some(kinds) => {
            for kind in kinds {
                let kind = Kind::new(kind.as_str());
                rows.extend(db.incident(node, None, Some(&kind), view)?);
            }
        }
        None => rows.extend(db.incident(node, None, None, view)?),
    }
    let ids: BTreeSet<NodeId> = rows.into_iter().map(|(id, _)| id).collect();
    Ok(ids
        .into_iter()
        .filter_map(|id| db.fetch_latest(id, view))
        .filter(|edge| step.edge.matches(edge))
        .filter(|edge| ends(edge, &step.from).any(|end| end.node() == node))
        .collect())
}

/// The kinds `selector` can match, when it says. Asking the index for them
/// by name reads less, and fails when one is not indexed instead of
/// leaving it out.
fn kinds_of(selector: &Selector) -> Option<Vec<String>> {
    match selector {
        Selector::Kind(kind) => Some(vec![kind.clone()]),
        Selector::KindIn(kinds) => Some(kinds.clone()),
        Selector::All(parts) => parts.iter().find_map(kinds_of),
        _ => None,
    }
}
