//! Enclosure over place and membership (R14).
//!
//! `encloses` is reachability. It is not the place parent. Membership does not
//! change parents, homes, or positions (INV-R-ENCLOSURE-STORAGE).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;
use infinite_db::kind::Polarity;

use crate::cap::{Containment, Enclosure, Regions};
use crate::claim_graph::{endpoint_polarity, kind_claims};
use crate::family::bigraph::Bigraph;
use crate::family::place::PlaceForest;
use crate::mono::{Resolved, Sealed};
use crate::profile::Profile;
use crate::source::Admitted;

/// A member edge used only for enclosure.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Member {
    blob: NodeId,
    member: NodeId,
    region: Option<u64>,
}

/// Cycles in the enclosure graph.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EnclosureReport {
    /// Each cycle is a sorted node list.
    pub cycles: Vec<Vec<NodeId>>,
    /// Member claims that still have no tail or no head after the role map (D-R8).
    pub unoriented: Vec<NodeId>,
}

/// Members that sit in two regions.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RegionReport {
    /// Nodes named by two region values.
    pub multiply_assigned: Vec<NodeId>,
}

/// AND regions are orthogonal. OR regions are alternatives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decomp {
    And,
    Or,
}

/// Bigraph plus membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Higraph {
    bigraph: Bigraph,
    members: Vec<Member>,
    unoriented: Vec<NodeId>,
    out: BTreeMap<NodeId, Vec<NodeId>>,
    profile: Profile,
    /// Blob → decomposition. Absent means OR: two region values on one blob conflict.
    decomposition: BTreeMap<NodeId, Decomp>,
}

impl Higraph {
    /// Read enclosure and the underlying bigraph from claims the cut admitted.
    pub fn read(admitted: &Admitted, profile: &Profile) -> Sealed<Self> {
        let bigraph = Bigraph::read(admitted, profile);
        let (bigraph, _) = bigraph.into_parts();
        let (members, unoriented) = member_edges(admitted.claims(), profile);
        let out = enclosure_adj(bigraph.forest(), &members);
        Sealed::new(
            Self {
                bigraph,
                members,
                unoriented,
                out,
                profile: profile.clone(),
                decomposition: decompositions(admitted.claims(), profile),
            },
            admitted.cut(),
        )
    }

    /// The bigraph underneath. Membership is not part of it (INV-R-FORGET).
    pub fn bigraph(&self) -> &Bigraph {
        &self.bigraph
    }

    /// The place forest. Membership does not change it.
    pub fn forest(&self) -> &PlaceForest {
        self.bigraph.forest()
    }

    /// Enclosure cycles.
    pub fn enclosure_report(&self) -> EnclosureReport {
        EnclosureReport {
            cycles: directed_cycles(&self.out),
            unoriented: self.unoriented.clone(),
        }
    }

    /// A member with two region values inside one blob.
    ///
    /// An AND decomposition treats those values as orthogonal axes, so they
    /// are not a conflict. Values on unrelated blobs are not compared.
    pub fn region_report(&self) -> RegionReport {
        let mut by_blob: BTreeMap<(NodeId, NodeId), BTreeSet<u64>> = BTreeMap::new();
        for member in &self.members {
            if let Some(region) = member.region {
                by_blob
                    .entry((member.blob, member.member))
                    .or_default()
                    .insert(region);
            }
        }
        let mut multiply_assigned: Vec<NodeId> = by_blob
            .into_iter()
            .filter(|((blob, _), regions)| {
                regions.len() > 1 && self.decomposition.get(blob) != Some(&Decomp::And)
            })
            .map(|((_, member), _)| member)
            .collect();
        multiply_assigned.sort();
        multiply_assigned.dedup();
        RegionReport { multiply_assigned }
    }

    /// Nodes enclosed by both blobs, excluding the blobs.
    pub fn intersection(&self, left: NodeId, right: NodeId) -> Vec<NodeId> {
        let a: BTreeSet<NodeId> = self.enclosed(left).into_iter().collect();
        let b: BTreeSet<NodeId> = self.enclosed(right).into_iter().collect();
        a.intersection(&b).copied().collect()
    }

    /// Nodes enclosed by either blob.
    pub fn union_blobs(&self, left: NodeId, right: NodeId) -> Vec<NodeId> {
        let mut set: BTreeSet<NodeId> = self.enclosed(left).into_iter().collect();
        set.extend(self.enclosed(right));
        set.into_iter().collect()
    }
}

impl Sealed<Higraph> {
    /// Zoom to non-overlapping blobs. Overlap is [`Err`].
    ///
    /// Each enclosed node lifts to the blob that encloses it, then interior
    /// edges drop, the same rule as [`crate::combinator::contract`]. The cut is the one this
    /// higraph was sealed at.
    pub fn laminar_zoom(
        &self,
        blobs: &[NodeId],
    ) -> Sealed<Result<crate::claim_graph::ClaimGraph, Vec<NodeId>>> {
        self.map_ref(|higraph| higraph.laminar_zoom_at(blobs))
    }
}

impl Higraph {
    fn laminar_zoom_at(
        &self,
        blobs: &[NodeId],
    ) -> Result<crate::claim_graph::ClaimGraph, Vec<NodeId>> {
        let mut overlap = BTreeSet::new();
        for i in 0..blobs.len() {
            for j in (i + 1)..blobs.len() {
                for node in self.intersection(blobs[i], blobs[j]) {
                    overlap.insert(node);
                }
            }
        }
        if !overlap.is_empty() {
            return Err(overlap.into_iter().collect());
        }
        let mut blocks = Vec::new();
        for blob in blobs {
            let mut block = self.enclosed(*blob);
            block.push(*blob);
            block.sort();
            block.dedup();
            blocks.push(block);
        }
        Ok(crate::combinator::contract_at(
            self.bigraph.links(),
            &blocks,
        ))
    }
}

impl Enclosure for Higraph {
    fn enclosed(&self, blob: NodeId) -> Vec<NodeId> {
        let mut seen = BTreeSet::new();
        let mut stack = vec![blob];
        while let Some(node) = stack.pop() {
            let Some(next) = self.out.get(&node) else {
                continue;
            };
            for child in next {
                if seen.insert(*child) {
                    stack.push(*child);
                }
            }
        }
        seen.into_iter().collect()
    }

    fn encloses(&self, blob: NodeId, node: NodeId) -> bool {
        self.enclosed(blob).contains(&node)
    }
}

impl Regions for Higraph {
    fn regions(&self) -> Vec<(u64, Vec<NodeId>)> {
        let mut map: BTreeMap<u64, BTreeSet<NodeId>> = BTreeMap::new();
        for member in &self.members {
            if let Some(region) = member.region {
                map.entry(region).or_default().insert(member.member);
            }
        }
        map.into_iter()
            .map(|(region, nodes)| (region, nodes.into_iter().collect()))
            .collect()
    }
}

fn member_edges(claims: &[Claim], profile: &Profile) -> (Vec<Member>, Vec<NodeId>) {
    let mut members = Vec::new();
    let mut unoriented = Vec::new();
    for kind in &profile.membership_kinds {
        for claim in kind_claims(claims, kind) {
            let region = claim
                .tags()
                .get(profile.region_tag)
                .or_else(|| profile.membership_region(claim.kind().as_str()));
            let tails: Vec<NodeId> = claim
                .endpoints()
                .iter()
                .filter(|end| {
                    endpoint_polarity(claim.kind().as_str(), end, profile) == Polarity::Tail
                })
                .map(|end| end.node())
                .collect();
            let heads: Vec<NodeId> = claim
                .endpoints()
                .iter()
                .filter(|end| {
                    endpoint_polarity(claim.kind().as_str(), end, profile) == Polarity::Head
                })
                .map(|end| end.node())
                .collect();
            if tails.is_empty() || heads.is_empty() {
                unoriented.push(claim.id());
                continue;
            }
            for blob in tails {
                for member in &heads {
                    members.push(Member {
                        blob,
                        member: *member,
                        region,
                    });
                }
            }
        }
    }
    members.sort_by_key(|member| (member.blob, member.member, member.region));
    unoriented.sort();
    unoriented.dedup();
    (members, unoriented)
}

fn enclosure_adj(forest: &PlaceForest, members: &[Member]) -> BTreeMap<NodeId, Vec<NodeId>> {
    let mut out: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
    for node in forest.node_ids() {
        for child in forest.children_of(node) {
            out.entry(node).or_default().insert(child);
        }
    }
    for member in members {
        out.entry(member.blob).or_default().insert(member.member);
    }
    out.into_iter()
        .map(|(node, next)| (node, next.into_iter().collect()))
        .collect()
}

fn directed_cycles(out: &BTreeMap<NodeId, Vec<NodeId>>) -> Vec<Vec<NodeId>> {
    let mut nodes: BTreeSet<NodeId> = out.keys().copied().collect();
    for next in out.values() {
        nodes.extend(next.iter().copied());
    }
    let mut color = BTreeMap::new();
    let mut stack = Vec::new();
    let mut found = Vec::new();
    for node in nodes {
        walk(node, out, &mut color, &mut stack, &mut found);
    }
    found.sort();
    found.dedup();
    found
}

fn walk(
    node: NodeId,
    out: &BTreeMap<NodeId, Vec<NodeId>>,
    color: &mut BTreeMap<NodeId, u8>,
    stack: &mut Vec<NodeId>,
    found: &mut Vec<Vec<NodeId>>,
) {
    match color.get(&node).copied() {
        Some(1) => {
            if let Some(at) = stack.iter().position(|stacked| *stacked == node) {
                let mut cycle = stack[at..].to_vec();
                cycle.sort();
                cycle.dedup();
                found.push(cycle);
            }
            return;
        }
        Some(2) => return,
        _ => {}
    }
    color.insert(node, 1);
    stack.push(node);
    if let Some(next) = out.get(&node) {
        for child in next {
            walk(*child, out, color, stack, found);
        }
    }
    stack.pop();
    color.insert(node, 2);
}

fn decompositions(claims: &[Claim], profile: &Profile) -> BTreeMap<NodeId, Decomp> {
    let mut map = BTreeMap::new();
    for claim in kind_claims(claims, &profile.decomposition_kind) {
        let Some(blob) = claim
            .endpoints()
            .iter()
            .find(|end| endpoint_polarity(claim.kind().as_str(), end, profile) == Polarity::Tail)
            .map(|end| end.node())
        else {
            continue;
        };
        let kind = match claim.payload() {
            b"AND" => Decomp::And,
            _ => Decomp::Or,
        };
        map.insert(blob, kind);
    }
    map
}

/// A non-empty conflict. An empty list is not a sentinel node.
pub fn unresolved(nodes: Vec<NodeId>) -> Option<Resolved<()>> {
    let node = *nodes.first()?;
    Some(Resolved::Unresolved {
        node,
        candidates: nodes,
    })
}
