//! Enclosure over place and membership (R14).
//!
//! `encloses` is reachability. It is not the place parent. Membership does not
//! change parents, homes, or positions (INV-R-ENCLOSURE-STORAGE).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::SealedCut;
use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;
use infinite_db::kind::Polarity;

use crate::cap::{Containment, Enclosure, Regions};
use crate::claim_graph::kind_claims;
use crate::family::bigraph::Bigraph;
use crate::family::place::PlaceForest;
use crate::mono::{Resolved, Sealed};
use crate::profile::Profile;

/// A member edge used only for enclosure.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Member {
    blob: NodeId,
    member: NodeId,
    region: Option<u64>,
}

/// Cycles in the enclosure graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnclosureReport {
    /// Each cycle is a sorted node list.
    pub cycles: Vec<Vec<NodeId>>,
}

/// Members that sit in two regions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionReport {
    /// Nodes named by two region values.
    pub multiply_assigned: Vec<NodeId>,
}

/// Bigraph plus membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Higraph {
    bigraph: Bigraph,
    members: Vec<Member>,
    out: BTreeMap<NodeId, Vec<NodeId>>,
    profile: Profile,
}

impl Higraph {
    /// Read enclosure and the underlying bigraph at `cut`.
    pub fn read(claims: &[Claim], profile: &Profile, cut: &SealedCut) -> Sealed<Self> {
        let bigraph = Bigraph::read(claims, profile, cut);
        let (bigraph, cut) = bigraph.into_parts();
        let members = member_edges(claims, profile);
        let out = enclosure_adj(bigraph.forest(), &members);
        Sealed::new(
            Self {
                bigraph,
                members,
                out,
                profile: profile.clone(),
            },
            &cut,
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
        }
    }

    /// Nodes that carry two region values.
    pub fn region_report(&self) -> RegionReport {
        let mut by_member: BTreeMap<NodeId, BTreeSet<u64>> = BTreeMap::new();
        for member in &self.members {
            if let Some(region) = member.region {
                by_member.entry(member.member).or_default().insert(region);
            }
        }
        let mut multiply_assigned: Vec<NodeId> = by_member
            .into_iter()
            .filter(|(_, regions)| regions.len() > 1)
            .map(|(node, _)| node)
            .collect();
        multiply_assigned.sort();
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

    /// Selecting overlapping blobs is [`Resolved::Unresolved`].
    pub fn laminar_zoom(
        &self,
        blobs: &[NodeId],
        cut: &SealedCut,
    ) -> Sealed<Result<(), Vec<NodeId>>> {
        let mut overlap = BTreeSet::new();
        for i in 0..blobs.len() {
            for j in (i + 1)..blobs.len() {
                for node in self.intersection(blobs[i], blobs[j]) {
                    overlap.insert(node);
                }
            }
        }
        let result = if overlap.is_empty() {
            Ok(())
        } else {
            Err(overlap.into_iter().collect())
        };
        Sealed::new(result, cut)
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

fn member_edges(claims: &[Claim], profile: &Profile) -> Vec<Member> {
    let mut members = Vec::new();
    for kind in &profile.membership_kinds {
        for claim in kind_claims(claims, kind) {
            let region = claim.tags().get(profile.region_tag);
            let tails: Vec<NodeId> = claim
                .endpoints()
                .iter()
                .filter(|end| end.polarity() == Polarity::Tail)
                .map(|end| end.node())
                .collect();
            let heads: Vec<NodeId> = claim
                .endpoints()
                .iter()
                .filter(|end| end.polarity() == Polarity::Head)
                .map(|end| end.node())
                .collect();
            if tails.is_empty() && heads.is_empty() {
                let mut nodes: Vec<NodeId> =
                    claim.endpoints().iter().map(|end| end.node()).collect();
                nodes.sort();
                if let Some(blob) = nodes.first().copied() {
                    for member in nodes.into_iter().skip(1) {
                        members.push(Member {
                            blob,
                            member,
                            region,
                        });
                    }
                }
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
    members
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

/// Used by laminar zoom's sealed report. Re-exported through the method.
pub fn unresolved(nodes: Vec<NodeId>) -> Resolved<()> {
    Resolved::Unresolved {
        node: nodes.first().copied().unwrap_or(NodeId::from_raw(0)),
        candidates: nodes,
    }
}
