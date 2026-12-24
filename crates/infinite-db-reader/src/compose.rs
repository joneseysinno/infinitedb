//! Bigraph composition and distributive expansion (D-R12, D-R13).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
#[cfg(feature = "higraph")]
use infinite_db::tags::TagId;
use infinite_db::tags::TagSet;

#[cfg(feature = "higraph")]
use crate::cap::{AttachMode, Enclosure};
use crate::cap::{Containment, Interface};
use crate::combinator::derived_id;
use crate::family::bigraph::Bigraph;
#[cfg(feature = "higraph")]
use crate::family::higraph::Higraph;
use crate::mono::Sealed;
#[cfg(feature = "higraph")]
use crate::pool::DescentPool;
use crate::profile::Profile;
use crate::source::{Admitted, latest};

/// Plug an inner root into an outer site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Binding {
    /// Site index on the outer bigraph.
    pub site: u64,
    /// Root of the inner bigraph.
    pub root: NodeId,
}

/// Why a composition did not fully resolve.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct CompositionReport {
    /// Duplicate bindings, shared node ids, or ambiguous names.
    pub clashes: Vec<String>,
    /// A bound root was not a root of the inner bigraph. Values are site indices.
    pub site_arity: Vec<u64>,
    /// An open name had a different number of endpoints on the two sides. Values are names.
    pub name_arity: Vec<u64>,
    /// Outer sites with no binding.
    pub unbound_sites: Vec<u64>,
    /// `outer` and `inner` were sealed at different cuts, so nothing was plugged.
    pub cut_mismatch: bool,
}

/// One implied edge of a distributive expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImpliedEdge {
    /// Member that replaced the blob.
    pub member: NodeId,
    /// Endpoint nodes of the implied edge, sorted.
    pub ends: Vec<NodeId>,
}

/// Resume point for [`expand_distributive`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Continuation {
    /// Index into the sorted member list.
    pub index: usize,
}

/// Plug `inner` into `outer`. The result is a view; nothing is written (D-R12).
///
/// Both bigraphs must be sealed at the same cut. A mismatch sets
/// [`CompositionReport::cut_mismatch`] and leaves `outer` unchanged. The
/// result is sealed at `outer`'s cut either way.
pub fn compose(
    outer_sealed: &Sealed<Bigraph>,
    inner_sealed: &Sealed<Bigraph>,
    bindings: &[Binding],
) -> Sealed<(Bigraph, CompositionReport)> {
    if outer_sealed.cut() != inner_sealed.cut() {
        return outer_sealed.map_ref(|outer| {
            (
                outer.clone(),
                CompositionReport {
                    cut_mismatch: true,
                    ..CompositionReport::default()
                },
            )
        });
    }
    let cut = outer_sealed.cut().clone();
    let outer = outer_sealed.value();
    let inner = inner_sealed.value();
    let mut report = CompositionReport::default();
    let sites = outer.sites();
    let site_indexes: BTreeSet<u64> = sites.iter().map(|(_, index)| *index).collect();
    let mut bound: BTreeMap<u64, NodeId> = BTreeMap::new();
    for binding in bindings {
        if bound.insert(binding.site, binding.root).is_some() {
            report
                .clashes
                .push(format!("site {} bound twice", binding.site));
        }
        if !site_indexes.contains(&binding.site) {
            report
                .clashes
                .push(format!("site {} is not on the outer", binding.site));
        }
        if !matches!(
            inner.parent_of(binding.root),
            crate::mono::Resolved::Known(None)
        ) {
            report.site_arity.push(binding.site);
        }
    }
    for (_, index) in &sites {
        if !bound.contains_key(index) {
            report.unbound_sites.push(*index);
        }
    }
    report.unbound_sites.sort();
    report.unbound_sites.dedup();
    report.clashes.sort();
    report.clashes.dedup();

    let outer_nodes: BTreeSet<NodeId> = outer.forest().node_ids().into_iter().collect();
    let inner_nodes: BTreeSet<NodeId> = inner.forest().node_ids().into_iter().collect();
    let site_nodes: BTreeSet<NodeId> = sites.iter().map(|(node, _)| *node).collect();
    for node in &inner_nodes {
        if outer_nodes.contains(node) && !site_nodes.contains(node) {
            report
                .clashes
                .push(format!("node {node} is in both bigraphs"));
        }
    }

    let removed: BTreeSet<NodeId> = sites
        .iter()
        .filter(|(_, index)| bound.contains_key(index))
        .map(|(node, _)| *node)
        .collect();
    let root_for_site: BTreeMap<NodeId, NodeId> = sites
        .iter()
        .filter_map(|(node, index)| bound.get(index).map(|root| (*node, *root)))
        .collect();

    if outer.profile() != inner.profile() {
        report.clashes.push("profiles differ".into());
    }
    let profile = outer.profile().clone();

    let outer_places = Places::of(outer.forest());
    let inner_places = Places::of(inner.forest());
    let plugged: BTreeSet<NodeId> = root_for_site.values().copied().collect();
    let mut claims = Vec::new();
    let mut place_n = 1u128;
    for node in outer.forest().node_ids() {
        if removed.contains(&node) {
            continue;
        }
        for parent in outer.forest().parent_candidates(node) {
            if removed.contains(&parent) {
                continue;
            }
            claims.push(place_from(
                &outer_places,
                place_n,
                parent,
                node,
                node,
                true,
                &profile,
            ));
            place_n += 1;
        }
    }
    for (site, root) in &root_for_site {
        if let crate::mono::Resolved::Known(Some(parent)) = outer.parent_of(*site) {
            claims.push(place_from(
                &outer_places,
                place_n,
                parent,
                *root,
                *site,
                false,
                &profile,
            ));
            place_n += 1;
        }
    }
    for node in inner.forest().node_ids() {
        if plugged.contains(&node) {
            continue;
        }
        for parent in inner.forest().parent_candidates(node) {
            claims.push(place_from(
                &inner_places,
                place_n,
                parent,
                node,
                node,
                true,
                &profile,
            ));
            place_n += 1;
        }
    }
    claims.extend(fuse_links(outer, inner, &profile, &mut report));
    // Read from two views at this cut or branch, so admitted already.
    let admitted = Admitted::from_cut_claims(latest(&claims), &cut);
    let view = Bigraph::read(&admitted, &profile);
    let (view, _) = view.into_parts();
    outer_sealed.map_ref(|_| (view, report))
}

fn fuse_links(
    outer: &Bigraph,
    inner: &Bigraph,
    profile: &Profile,
    report: &mut CompositionReport,
) -> Vec<Claim> {
    let name_of = |edge: &crate::claim_graph::Edge| -> Vec<u64> {
        let mut values = Vec::new();
        for end in &edge.ends {
            for (tag, value) in &end.tags {
                if *tag == profile.name_tag {
                    values.push(*value);
                }
            }
        }
        values.sort();
        values.dedup();
        values
    };
    let mut by_name: BTreeMap<
        u64,
        (
            Vec<&crate::claim_graph::Edge>,
            Vec<&crate::claim_graph::Edge>,
        ),
    > = BTreeMap::new();
    let mut plain = Vec::new();
    for (side, edge) in outer
        .links()
        .edges()
        .into_iter()
        .map(|edge| (0u8, edge))
        .chain(inner.links().edges().into_iter().map(|edge| (1u8, edge)))
    {
        let names = name_of(edge);
        if names.is_empty() {
            plain.push(edge.claim.clone());
            continue;
        }
        for name in names {
            let entry = by_name.entry(name).or_default();
            if side == 0 {
                entry.0.push(edge);
            } else {
                entry.1.push(edge);
            }
        }
    }
    let mut fused_ids = BTreeSet::new();
    let mut claims = plain;
    for (name, (outer_edges, inner_edges)) in &by_name {
        let arity = |edges: &[&crate::claim_graph::Edge]| -> usize {
            edges
                .iter()
                .flat_map(|edge| edge.ends.iter())
                .filter(|end| {
                    end.tags
                        .iter()
                        .any(|(tag, value)| *tag == profile.name_tag && *value == *name)
                })
                .count()
        };
        if outer_edges.is_empty() {
            report.clashes.push(format!("name {name} unbound"));
            for edge in inner_edges {
                if fused_ids.insert(edge.id) {
                    claims.push(edge.claim.clone());
                }
            }
            continue;
        }
        if !inner_edges.is_empty() && arity(outer_edges) != arity(inner_edges) {
            report.name_arity.push(*name);
        }
        if inner_edges.is_empty() {
            for edge in outer_edges {
                if fused_ids.insert(edge.id) {
                    claims.push(edge.claim.clone());
                }
            }
            continue;
        }
        let mut ids = Vec::new();
        let mut ends = Vec::new();
        let mut weight = 0u64;
        let mut source = None;
        for edge in outer_edges.iter().chain(inner_edges.iter()) {
            fused_ids.insert(edge.id);
            ids.push(edge.id.raw());
            weight = weight.saturating_add(edge.weight);
            if source.is_none() {
                source = Some(edge.claim.clone());
            }
            ends.extend(edge.ends.iter().cloned());
        }
        ids.sort();
        ends.sort_by_key(|end| (end.node, end.role.clone(), end.polarity as u8));
        ends.dedup_by(|left, right| left.node == right.node && left.polarity == right.polarity);
        let id = crate::combinator::derived_id(&ids);
        let source = source.expect("fused edges");
        let mut tags = TagSet::new();
        tags.insert(profile.weight_tag, weight.max(1));
        let endpoints = ends
            .iter()
            .map(|end| {
                let mut endpoint =
                    Endpoint::new(Role::new(&end.role), end.node).with_polarity(end.polarity);
                if !end.tags.is_empty() {
                    let mut set = TagSet::new();
                    for (tag, value) in &end.tags {
                        set.insert(*tag, *value);
                    }
                    endpoint = endpoint.with_tags(set);
                }
                endpoint
            })
            .collect();
        claims.push(
            Claim::new(id, source.revision(), source.scope(), source.kind().clone())
                .with_directionality(source.directionality())
                .with_provenance(source.provenance().clone())
                .with_endpoints(endpoints)
                .with_tags(tags),
        );
    }
    let _ = fused_ids;
    claims
}

/// Page of implied edges for distributive endpoints of `edge` (D-R13).
#[cfg(feature = "higraph")]
pub fn expand_distributive(
    view: &Higraph,
    edge: NodeId,
    limit: usize,
    from: usize,
    pool: &DescentPool,
) -> (Vec<ImpliedEdge>, Option<Continuation>) {
    let Some(found) = view.bigraph().links().edge(edge) else {
        return (Vec::new(), None);
    };
    let mut members = BTreeSet::new();
    for end in &found.ends {
        if attach_is_distributive(end, view.bigraph().profile().attachment_tag) {
            members.extend(view.enclosed(end.node));
        }
    }
    let members: Vec<NodeId> = members.into_iter().collect();
    if from >= members.len() || limit == 0 {
        return (Vec::new(), None);
    }
    let end = (from + limit).min(members.len());
    let page = members[from..end].to_vec();
    let fixed: Vec<NodeId> = found
        .ends
        .iter()
        .filter(|end| !attach_is_distributive(end, view.bigraph().profile().attachment_tag))
        .map(|end| end.node)
        .collect();
    let implied = pool.map(page, |member| {
        let mut ends = fixed.clone();
        ends.push(member);
        ends.sort();
        ImpliedEdge { member, ends }
    });
    let next = if end < members.len() {
        Some(Continuation { index: end })
    } else {
        None
    };
    (implied, next)
}

#[cfg(feature = "higraph")]
fn attach_is_distributive(end: &crate::claim_graph::End, tag: TagId) -> bool {
    end.tags
        .iter()
        .any(|(id, value)| *id == tag && *value == crate::ATTACH_DISTRIBUTIVE)
        || matches!(
            crate::family::bigraph::attach_mode(&end.tags, tag),
            Some(AttachMode::Distributive)
        )
}

/// Place claims by the nodes they name.
struct Places<'a> {
    claims: &'a [Claim],
    /// For each node, positions in `claims`, ascending.
    naming: BTreeMap<NodeId, Vec<usize>>,
}

impl<'a> Places<'a> {
    fn of(forest: &'a crate::family::place::PlaceForest) -> Self {
        let claims = forest.place_claims();
        let mut naming: BTreeMap<NodeId, Vec<usize>> = BTreeMap::new();
        for (at, claim) in claims.iter().enumerate() {
            for end in claim.endpoints() {
                naming.entry(end.node()).or_default().push(at);
            }
        }
        Self { claims, naming }
    }

    /// The first claim that names both.
    fn naming_both(&self, left: NodeId, right: NodeId) -> Option<&'a Claim> {
        let (mut few, mut many) = (self.naming.get(&left)?, self.naming.get(&right)?);
        if few.len() > many.len() {
            std::mem::swap(&mut few, &mut many);
        }
        let at = few.iter().find(|at| many.binary_search(at).is_ok())?;
        Some(&self.claims[*at])
    }
}

fn place_from(
    places: &Places<'_>,
    salt: u128,
    parent: NodeId,
    child: NodeId,
    witness: NodeId,
    keep_tags: bool,
    profile: &Profile,
) -> Claim {
    let source = places.naming_both(parent, witness);
    let revision = source
        .map(|claim| claim.revision())
        .unwrap_or(RevisionId::legacy(1));
    let scope = source.map(|claim| claim.scope()).unwrap_or(SpaceId(1));
    let provenance = source
        .map(|claim| claim.provenance().clone())
        .unwrap_or_default();
    let mut claim = Claim::new(
        NodeId::from_raw(derived_id(&[salt, parent.raw(), child.raw()]).raw()),
        revision,
        scope,
        Kind::new(
            profile
                .containment_kind_list()
                .first()
                .map(String::as_str)
                .unwrap_or(&profile.containment_kind),
        ),
    )
    .with_directionality(Directionality::Directed)
    .with_provenance(provenance)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), parent).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), child).with_polarity(Polarity::Head),
    ]);
    if keep_tags {
        if let Some(source) = source {
            claim = claim.with_tags(source.tags().clone());
        }
    }
    claim
}
