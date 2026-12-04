//! Shared claim fixtures. F-MIX, F-CONFLICT, and the code-shape stand-in.
//!
//! Labels are generic. The code-shape comments name the roles; the claim kinds
//! do not carry code text.

use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::tags::{TagId, TagSet};

use crate::ATTACH_BOUNDARY;
use crate::ATTACH_DISTRIBUTIVE;
use crate::profile::Profile;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn undirected(edge: u128, nodes: &[u128]) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_endpoints(
        nodes
            .iter()
            .map(|node| Endpoint::new(Role::new("n"), id(*node)))
            .collect(),
    )
}

fn place(edge: u128, parent: u128, child: u128) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("place"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), id(parent)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), id(child)).with_polarity(Polarity::Head),
    ])
}

fn member(edge: u128, blob: u128, node: u128) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("member"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("blob"), id(blob)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("part"), id(node)).with_polarity(Polarity::Head),
    ])
}

fn tag(id: TagId, value: u64) -> TagSet {
    let mut tags = TagSet::new();
    tags.insert(id, value);
    tags
}

/// Twelve nodes, two charts' worth of place structure, the edges the families share.
pub fn mix_claims() -> Vec<Claim> {
    let profile = Profile::bigraph();
    let mut link_201 = undirected(201, &[8, 9]);
    let mut ends = link_201.endpoints().to_vec();
    ends[1] = ends[1].clone().with_tags(tag(profile.name_tag, 7));
    link_201 = link_201.with_endpoints(ends);

    let mut distributive = undirected(205, &[9, 5]);
    let mut ends = distributive.endpoints().to_vec();
    ends[1] = ends[1]
        .clone()
        .with_tags(tag(profile.attachment_tag, ATTACH_DISTRIBUTIVE));
    distributive = distributive.with_endpoints(ends);

    let mut boundary = undirected(206, &[10, 3]);
    let mut ends = boundary.endpoints().to_vec();
    ends[1] = ends[1]
        .clone()
        .with_tags(tag(profile.attachment_tag, ATTACH_BOUNDARY));
    boundary = boundary.with_endpoints(ends);

    let mut site = place(108, 3, 10);
    site = site.with_tags(tag(profile.site_tag, 0));

    let mut region_a = member(301, 5, 12);
    region_a = region_a.with_tags(tag(profile.region_tag, 1));
    let mut region_b = member(306, 7, 12);
    region_b = region_b.with_tags(tag(profile.region_tag, 2));

    let mut claims = vec![
        place(100, 1, 4),
        place(101, 1, 5),
        place(102, 4, 11),
        place(103, 2, 6),
        place(104, 2, 7),
        place(105, 2, 8),
        place(106, 6, 12),
        place(107, 3, 9),
        site,
        undirected(200, &[5, 7]),
        link_201,
        undirected(202, &[5, 6, 7]),
        directed_hyper(203, &[9, 10], &[5, 6, 8]),
        undirected(204, &[202, 8]),
        distributive,
        boundary,
        undirected(207, &[5, 7]),
        member(300, 5, 11),
        region_a,
        member(302, 7, 11),
        member(303, 7, 8),
        region_b,
    ];
    claims.sort_by_key(|claim| claim.id());
    claims
}

fn directed_hyper(edge: u128, tails: &[u128], heads: &[u128]) -> Claim {
    let mut endpoints = Vec::new();
    for tail in tails {
        endpoints.push(Endpoint::new(Role::new("tail"), id(*tail)).with_polarity(Polarity::Tail));
    }
    for head in heads {
        endpoints.push(Endpoint::new(Role::new("head"), id(*head)).with_polarity(Polarity::Head));
    }
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(endpoints)
}

/// Two parents for one node, and two member edges that cycle.
pub fn conflict_claims() -> Vec<Claim> {
    vec![
        place(1, 10, 30),
        place(2, 20, 30),
        member(3, 40, 41),
        member(4, 41, 40),
    ]
}

/// A two-node inner bigraph: root 50 contains 51.
pub fn inner_bigraph() -> Vec<Claim> {
    vec![place(400, 50, 51)]
}

/// Blobs, chapters, and a declared port. Kinds stay generic.
pub fn code_shape_claims() -> Vec<Claim> {
    let profile = Profile::higraph();
    let mut shared_a = member(30, 8, 9);
    shared_a = shared_a.with_tags(tag(profile.region_tag, 1));
    let mut shared_b = member(31, 10, 9);
    shared_b = shared_b.with_tags(tag(profile.region_tag, 2));
    let mut topic_a = member(40, 14, 13);
    topic_a = topic_a.with_tags(tag(profile.region_tag, 1));
    let mut topic_b = member(41, 14, 13);
    topic_b = topic_b.with_tags(tag(profile.region_tag, 2));
    let mut distributive = undirected(50, &[11, 10]);
    let mut ends = distributive.endpoints().to_vec();
    ends[1] = ends[1]
        .clone()
        .with_tags(tag(profile.attachment_tag, ATTACH_DISTRIBUTIVE));
    distributive = distributive.with_endpoints(ends);
    vec![
        place(1, 1, 2),
        place(2, 1, 3),
        place(3, 2, 4),
        place(4, 2, 5),
        place(5, 3, 6),
        place(6, 3, 7),
        member(20, 8, 4),
        member(21, 8, 5),
        shared_a,
        member(22, 10, 6),
        shared_b,
        distributive,
        topic_a,
        topic_b,
        port_declaration(60, 16, "soil"),
        undirected_role(61, 16, 17, "soil"),
    ]
}

/// The same shape without the port binding.
pub fn code_shape_without_binding() -> Vec<Claim> {
    code_shape_claims()
        .into_iter()
        .filter(|claim| claim.id() != id(61))
        .collect()
}

fn port_declaration(edge: u128, node: u128, role: &str) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("port"),
    )
    .with_endpoints(vec![
        Endpoint::new(Role::new(role), id(node)),
        Endpoint::new(Role::new(role), id(node)),
    ])
}

fn undirected_role(edge: u128, left: u128, right: u128, role: &str) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_endpoints(vec![
        Endpoint::new(Role::new(role), id(left)),
        Endpoint::new(Role::new("n"), id(right)),
    ])
}
