//! Combinators against an independent lift, and the monotonicity ledger (R15–R16).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::SealedCut;
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::tags::TagSet;
use infinite_db_reader::ReaderError;
use infinite_db_reader::admit;
use infinite_db_reader::cap::{Containment, Interface};
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::combinator::{
    clique_expand, compose_class, contract, contract_class, difference, difference_class,
    directed_expand, expand_class, filter, filter_class, forget_membership, forget_place,
    intersect, intersect_class, project, project_class, restrict_to_subtree, star_contract,
    star_expand, union, union_class,
};
use infinite_db_reader::compose::{Binding, compose};
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::fixture::{code_shape_claims, inner_bigraph, mix_claims};
use infinite_db_reader::mono::{MonoClass, Resolved};
use infinite_db_reader::pool::DescentPool;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::select::Selector;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn cut() -> SealedCut {
    SealedCut::at_ceiling(RevisionId::legacy(1))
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

fn place(edge: u128, parent: u128, child: u128, site: Option<u64>) -> Claim {
    let profile = Profile::bigraph();
    let mut claim = Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("place"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), id(parent)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), id(child)).with_polarity(Polarity::Head),
    ]);
    if let Some(value) = site {
        let mut tags = TagSet::new();
        tags.insert(profile.site_tag, value);
        claim = claim.with_tags(tags);
    }
    claim
}

fn directed(edge: u128, tails: &[u128], heads: &[u128]) -> Claim {
    let mut ends = Vec::new();
    for tail in tails {
        ends.push(Endpoint::new(Role::new("tail"), id(*tail)).with_polarity(Polarity::Tail));
    }
    for head in heads {
        ends.push(Endpoint::new(Role::new("head"), id(*head)).with_polarity(Polarity::Head));
    }
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(ends)
}

fn endpoint_sets(graph: &ClaimGraph) -> BTreeSet<Vec<NodeId>> {
    graph
        .edges()
        .into_iter()
        .map(|edge| edge.endpoint_key())
        .collect()
}

#[test]
fn classes_match_the_monotonicity_ledger() {
    assert_eq!(filter_class(&Selector::True), MonoClass::Monotone);
    assert_eq!(
        filter_class(&Selector::Not(Box::new(Selector::True))),
        MonoClass::NeedsSeal
    );
    assert_eq!(union_class(), MonoClass::Monotone);
    assert_eq!(intersect_class(), MonoClass::Monotone);
    assert_eq!(difference_class(), MonoClass::NeedsSeal);
    assert_eq!(project_class(), MonoClass::NeedsSeal);
    assert_eq!(contract_class(), MonoClass::NeedsSeal);
    assert_eq!(expand_class(), MonoClass::Monotone);
    assert_eq!(compose_class(), MonoClass::NeedsSeal);
    assert_eq!(
        MonoClass::Monotone.join(MonoClass::NeedsSeal),
        MonoClass::NeedsSeal
    );
}

#[test]
fn union_intersection_and_difference_obey_the_set_laws() {
    let left = ClaimGraph::from_claims(
        &[undirected(1, &[1, 2]), undirected(2, &[2, 3])],
        &Profile::multigraph(),
    );
    let right = ClaimGraph::from_claims(
        &[undirected(2, &[2, 3]), undirected(3, &[3, 4])],
        &Profile::multigraph(),
    );
    let joined = union(&left, &right);
    let swapped = union(&right, &left);
    assert_eq!(endpoint_sets(&joined), endpoint_sets(&swapped));
    let common = intersect(&left, &right);
    assert!(
        common
            .edges()
            .iter()
            .all(|edge| left.edge(edge.id).is_some() && right.edge(edge.id).is_some())
    );
    let profile = Profile::multigraph();
    let only_left = difference(
        &ClaimGraph::from_admitted(
            &admit(&[undirected(1, &[1, 2]), undirected(2, &[2, 3])], &cut()),
            &profile,
        ),
        &ClaimGraph::from_admitted(
            &admit(&[undirected(2, &[2, 3]), undirected(3, &[3, 4])], &cut()),
            &profile,
        ),
    )
    .unwrap()
    .into_parts()
    .0;
    assert!(
        only_left
            .edges()
            .iter()
            .all(|edge| right.edge(edge.id).is_none())
    );
    assert!(matches!(
        filter(&left, &Selector::Not(Box::new(Selector::True))),
        Err(ReaderError::NeedsSeal)
    ));
}

#[test]
fn star_expansion_roundtrips_and_directed_expansion_is_the_product() {
    let graph = ClaimGraph::from_claims(
        &[undirected(1, &[1, 2, 3]), undirected(2, &[3, 4])],
        &Profile::hypergraph(),
    );
    let expanded = star_expand(&graph);
    let contracted = star_contract(&expanded);
    assert_eq!(endpoint_sets(&contracted), endpoint_sets(&graph));
    let pairs = clique_expand(&graph);
    assert!(pairs.edges().iter().all(|edge| edge.ends.len() == 2));
    let wide = ClaimGraph::from_claims(
        &[directed(9, &[1, 2], &[3, 4, 5])],
        &Profile::directed_hypergraph(),
    );
    assert_eq!(directed_expand(&wide).edges().len(), 6);
    let separate = ClaimGraph::from_claims(&[undirected(9, &[1, 2, 3])], &Profile::hypergraph());
    let mut stripped = star_expand(&separate);
    stripped.graph = ClaimGraph::from_claims(&[], &Profile::hypergraph());
    let hollow = star_contract(&stripped);
    assert!(
        hollow.edges().iter().all(|edge| edge.ends.is_empty()),
        "contraction must follow the spokes, not the stashed edge"
    );
}

#[test]
fn zoom_matches_an_independent_ancestor_walk() {
    let mut claims = vec![
        place(1, 1, 2, None),
        place(2, 1, 3, None),
        place(3, 2, 4, None),
        place(4, 3, 6, None),
        undirected(10, &[4, 6]),
        undirected(11, &[2, 4]),
    ];
    let _ = &mut claims;
    let here = cut();
    let forest = PlaceForest::from_claims(&admit(&claims, &here), &Profile::bigraph());
    let links = ClaimGraph::from_admitted(&admit(&claims, &here), &Profile::hypergraph());
    let projected = project(&forest, &links, 1)
        .unwrap()
        .into_parts()
        .0
        .expect("resolved");
    let lift = |node: NodeId| -> NodeId {
        let mut cursor = node;
        loop {
            let Resolved::Known(depth) = forest.value().depth_of(cursor) else {
                return cursor;
            };
            if depth <= 1 {
                return cursor;
            }
            let Resolved::Known(Some(parent)) = forest.value().parent_of(cursor) else {
                return cursor;
            };
            cursor = parent;
        }
    };
    let mut expected = BTreeSet::new();
    for edge in links.value().edges() {
        let mut ends: Vec<NodeId> = edge.ends.iter().map(|end| lift(end.node)).collect();
        ends.sort();
        ends.dedup();
        if ends.len() >= 2 {
            expected.insert(ends);
        }
    }
    assert_eq!(endpoint_sets(&projected), expected);
    let inside = restrict_to_subtree(forest.value(), links.value(), id(2));
    let inside_ids: Vec<NodeId> = inside.edges().into_iter().map(|edge| edge.id).collect();
    assert_eq!(inside_ids, vec![id(11)]);
    assert!(!inside_ids.contains(&id(10)));
    let contracted = contract(&links, &[vec![id(2), id(4)], vec![id(3), id(6)]])
        .into_parts()
        .0;
    assert_eq!(endpoint_sets(&projected), endpoint_sets(&contracted));
}

#[test]
fn composition_is_associative_on_place() {
    let a = vec![place(100, 1, 2, Some(0))];
    let b = vec![place(101, 10, 11, Some(1))];
    let c = vec![place(102, 20, 21, None)];
    let here = cut();
    let profile = Profile::bigraph();
    let read = |claims: &[Claim]| Bigraph::read(&admit(claims, &here), &profile);
    let (ab, ab_report) = compose(
        &read(&a),
        &read(&b),
        &[Binding {
            site: 0,
            root: id(10),
        }],
    )
    .split();
    assert!(ab_report.clashes.is_empty(), "{ab_report:?}");
    let (left, left_report) = compose(
        &ab,
        &read(&c),
        &[Binding {
            site: 1,
            root: id(20),
        }],
    )
    .split();
    assert!(left_report.clashes.is_empty(), "{left_report:?}");
    let (bc, _bc_report) = compose(
        &read(&b),
        &read(&c),
        &[Binding {
            site: 1,
            root: id(20),
        }],
    )
    .split();
    let (right, _right_report) = compose(
        &read(&a),
        &bc,
        &[Binding {
            site: 0,
            root: id(10),
        }],
    )
    .split();
    assert_eq!(parents(left.value()), parents(right.value()));
    let _ = (inner_bigraph(), mix_claims(), code_shape_claims());
}

fn parents(view: &Bigraph) -> BTreeMap<NodeId, Vec<NodeId>> {
    view.forest()
        .node_ids()
        .into_iter()
        .map(|node| (node, view.forest().parent_candidates(node)))
        .filter(|(_, parents)| !parents.is_empty())
        .collect()
}

#[test]
fn forgetting_place_or_membership_does_not_invent_edges() {
    let claims = code_shape_claims();
    let here = cut();
    let higraph = Higraph::read(&admit(&claims, &here), &Profile::higraph())
        .into_parts()
        .0;
    let bigraph = forget_membership(&higraph);
    let forgotten_ids: Vec<NodeId> = forget_place(&bigraph)
        .edges()
        .into_iter()
        .map(|edge| edge.id)
        .collect();
    let link_ids: Vec<NodeId> = bigraph
        .links()
        .edges()
        .into_iter()
        .map(|edge| edge.id)
        .collect();
    assert_eq!(forgotten_ids, link_ids);
    assert!(
        forgotten_ids
            .iter()
            .any(|id| *id == infinite_db::NodeId::from_raw(50))
    );
    assert!(
        bigraph.sites().is_empty()
            || bigraph
                .sites()
                .iter()
                .all(|(node, _)| bigraph.forest().node_ids().contains(node))
    );
}

#[test]
fn contraction_sums_crossing_weights_and_drops_interior_edges() {
    let mut heavy = undirected(1, &[1, 3]);
    let mut tags = TagSet::new();
    tags.insert(Profile::graph().weight_tag, 4);
    heavy = heavy.with_tags(tags);
    let claims = [heavy, undirected(2, &[2, 4]), undirected(3, &[1, 2])];
    let graph = ClaimGraph::from_admitted(&admit(&claims, &cut()), &Profile::multigraph());
    let contracted = contract(&graph, &[vec![id(1), id(2)], vec![id(3), id(4)]])
        .into_parts()
        .0;
    assert_eq!(contracted.edges().len(), 1);
    assert_eq!(contracted.edges()[0].weight, 5);
}

#[test]
fn distributive_pages_match_one_shot_and_the_pool() {
    let sealed = Higraph::read(&admit(&code_shape_claims(), &cut()), &Profile::higraph());
    let pool = DescentPool::with_limit(2);
    let (all, _) =
        infinite_db_reader::compose::expand_distributive(sealed.value(), id(50), 8, 0, &pool);
    let (first, next) =
        infinite_db_reader::compose::expand_distributive(sealed.value(), id(50), 1, 0, &pool);
    let (second, _) = infinite_db_reader::compose::expand_distributive(
        sealed.value(),
        id(50),
        8,
        next.unwrap().index,
        &DescentPool::with_limit(1),
    );
    let mut paged = first;
    paged.extend(second);
    assert_eq!(paged, all);
}

fn named_link(edge: u128, left: u128, right: u128, name: u64) -> Claim {
    let profile = Profile::bigraph();
    let mut tags = TagSet::new();
    tags.insert(profile.name_tag, name);
    let claim = undirected(edge, &[left, right]);
    let mut ends = claim.endpoints().to_vec();
    ends[0] = ends[0].clone().with_tags(tags.clone());
    ends[1] = ends[1].clone().with_tags(tags);
    claim.with_endpoints(ends)
}

fn link_ends(view: &Bigraph) -> BTreeSet<NodeId> {
    view.links()
        .edges()
        .into_iter()
        .flat_map(|edge| edge.ends.iter().map(|end| end.node))
        .collect()
}

#[test]
fn named_composition_fuses_and_associates() {
    let here = cut();
    let profile = Profile::bigraph();
    let read = |claims: &[Claim]| Bigraph::read(&admit(claims, &here), &profile);
    let a = vec![place(100, 1, 2, Some(0)), named_link(200, 3, 4, 9)];
    let b = vec![place(110, 10, 11, Some(1)), named_link(210, 13, 14, 9)];
    let c = vec![place(120, 20, 21, None), named_link(220, 22, 23, 9)];
    let plug = |outer: &infinite_db_reader::Sealed<Bigraph>,
                inner: &infinite_db_reader::Sealed<Bigraph>,
                site: u64,
                root: u128| {
        compose(
            outer,
            inner,
            &[Binding {
                site,
                root: id(root),
            }],
        )
        .split()
    };
    let (ab, ab_report) = plug(&read(&a), &read(&b), 0, 10);
    assert!(ab_report.clashes.is_empty(), "{ab_report:?}");
    let (left, left_report) = plug(&ab, &read(&c), 1, 20);
    assert!(left_report.clashes.is_empty(), "{left_report:?}");
    let (bc, bc_report) = plug(&read(&b), &read(&c), 1, 20);
    assert!(bc_report.clashes.is_empty(), "{bc_report:?}");
    let (right, right_report) = plug(&read(&a), &bc, 0, 10);
    assert!(right_report.clashes.is_empty(), "{right_report:?}");
    assert_eq!(left.value().links().edges().len(), 1);
    assert_eq!(link_ends(left.value()), link_ends(right.value()));
    assert_eq!(link_ends(left.value()).len(), 6);

    let one_end = {
        let claim = named_link(211, 15, 16, 9);
        let mut ends = claim.endpoints().to_vec();
        ends[1] = Endpoint::new(Role::new("n"), id(16));
        claim.with_endpoints(ends)
    };
    let narrow = vec![place(110, 10, 11, None), one_end];
    let (_, mismatch) = plug(&read(&a), &read(&narrow), 0, 10);
    assert!(mismatch.name_arity.contains(&9));

    let mut renamed = profile.clone();
    renamed.name = "renamed".into();
    let other = Bigraph::read(&admit(&b, &here), &renamed);
    let (still, clash) = plug(&read(&a), &other, 0, 10);
    assert!(clash.clashes.iter().any(|item| item == "profiles differ"));
    assert!(still.value().forest().node_ids().contains(&id(10)));
}
