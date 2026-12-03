//! Bigraph composition and distributive expansion (D-R12, D-R13).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::SealedCut;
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
use crate::pool::DescentPool;
use crate::profile::Profile;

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
pub struct CompositionReport {
    /// Duplicate bindings, shared node ids, or ambiguous names.
    pub clashes: Vec<String>,
    /// A root was not a root, or a name arity did not match.
    pub arity_mismatches: Vec<u64>,
    /// Outer sites with no binding.
    pub unbound_sites: Vec<u64>,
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
pub fn compose(
    outer: &Bigraph,
    inner: &Bigraph,
    bindings: &[Binding],
    cut: &SealedCut,
) -> Sealed<(Bigraph, CompositionReport)> {
    let mut report = CompositionReport::default();
    let sites = outer.sites();
    let mut bound: BTreeMap<u64, NodeId> = BTreeMap::new();
    for binding in bindings {
        if bound.insert(binding.site, binding.root).is_some() {
            report
                .clashes
                .push(format!("site {} bound twice", binding.site));
        }
        if !sites.iter().any(|(_, index)| *index == binding.site) {
            report
                .clashes
                .push(format!("site {} is not on the outer", binding.site));
        }
        if !matches!(
            inner.parent_of(binding.root),
            crate::mono::Resolved::Known(None)
        ) {
            report.arity_mismatches.push(binding.site);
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
            claims.push(place_claim(place_n, parent, node, site_value(outer, node)));
            place_n += 1;
        }
    }
    for (site, root) in &root_for_site {
        if let crate::mono::Resolved::Known(Some(parent)) = outer.parent_of(*site) {
            claims.push(place_claim(place_n, parent, *root, None));
            place_n += 1;
        }
    }
    for node in inner.forest().node_ids() {
        if root_for_site.values().any(|root| root == &node) {
            continue;
        }
        for parent in inner.forest().parent_candidates(node) {
            claims.push(place_claim(place_n, parent, node, site_value(inner, node)));
            place_n += 1;
        }
    }
    for edge in outer
        .links()
        .edges()
        .into_iter()
        .chain(inner.links().edges())
    {
        claims.push(edge.claim.clone());
    }
    let profile = Profile::bigraph();
    let view = Bigraph::read(&claims, &profile, cut);
    let (view, _) = view.into_parts();
    Sealed::new((view, report), cut)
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

fn site_value(view: &Bigraph, node: NodeId) -> Option<u64> {
    view.sites()
        .iter()
        .find(|(site, _)| *site == node)
        .map(|(_, value)| *value)
}

fn place_claim(id: u128, parent: NodeId, child: NodeId, site: Option<u64>) -> Claim {
    let mut claim = Claim::new(
        NodeId::from_raw(derived_id(&[id, parent.raw(), child.raw()]).raw()),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("place"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), parent).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), child).with_polarity(Polarity::Head),
    ]);
    if let Some(value) = site {
        let mut tags = TagSet::new();
        tags.insert(Profile::bigraph().site_tag, value);
        claim = claim.with_tags(tags);
    }
    claim
}
