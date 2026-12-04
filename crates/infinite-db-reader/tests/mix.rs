//! F-MIX: one ledger, every family (R23).

use std::collections::BTreeSet;
use std::time::Duration;

use infinite_db::SealedCut;
use infinite_db::claim::Claim;
use infinite_db::ids::{NodeId, RevisionId};
use infinite_db::kind::Directionality;
use infinite_db_reader::admit;
use infinite_db_reader::cap::{Adjacency, Containment, Dir, Nodes};
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::graph::{multi_graph, simple_graph};
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::fixture::mix_claims;
use infinite_db_reader::mono::Resolved;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::source::CutSource;

fn cut() -> SealedCut {
    SealedCut::at_ceiling(RevisionId::legacy(1))
}

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn excluded(kind: &str) -> bool {
    matches!(
        kind,
        "chart" | "place" | "judgment" | "error" | "frame" | "member"
    )
}

fn undirected_links(claims: &[Claim], binary: bool) -> Vec<&Claim> {
    claims
        .iter()
        .filter(|claim| {
            !claim.tombstone()
                && !excluded(claim.kind().as_str())
                && claim.directionality() == Directionality::Undirected
                && if binary {
                    claim.endpoints().len() == 2
                } else {
                    claim.endpoints().len() >= 2
                }
        })
        .collect()
}

fn pairs(claims: &[&Claim]) -> BTreeSet<BTreeSet<NodeId>> {
    claims
        .iter()
        .map(|claim| claim.endpoints().iter().map(|end| end.node()).collect())
        .collect()
}

#[test]
fn one_ledger_answers_every_family() {
    let claims = mix_claims();
    let cut = cut();
    let binary = undirected_links(&claims, true);
    let wide = undirected_links(&claims, false);
    let graph = Profile::graph();
    let simple = simple_graph(&admit(&claims, &cut), &graph).into_parts().0;
    let multi = multi_graph(&claims, &Profile::multigraph());
    let hyper = hyper::read(&claims, &Profile::hypergraph());
    let directed = hyper::read(&claims, &Profile::directed_hypergraph());
    let digraph = simple_graph(&admit(&claims, &cut), &Profile::digraph())
        .into_parts()
        .0;

    assert_eq!(simple.graph().edges().len(), pairs(&binary).len());
    assert_eq!(multi.graph().edges().len(), binary.len());
    assert!(simple.graph().edges().len() < multi.graph().edges().len());
    let parallel = simple
        .graph()
        .edges()
        .into_iter()
        .find(|edge| {
            edge.ends.iter().any(|end| end.node == id(5))
                && edge.ends.iter().any(|end| end.node == id(7))
        })
        .expect("merged parallel pair");
    assert_eq!(parallel.weight, 2);
    assert_eq!(hyper.graph().edges().len(), wide.len());
    assert!(wide.len() > binary.len());
    assert!(
        hyper.graph().has_node(id(202)),
        "an edge-on-edge endpoint is a node"
    );
    assert!(digraph.graph().edges().is_empty());
    assert_eq!(directed.graph().edges().len(), 1);
    assert_eq!(directed.graph().edges()[0].ends.len(), 5);
    let heads = directed.neighbours(id(9), Dir::Out);
    assert!(heads.contains(&id(5)) && heads.contains(&id(6)) && heads.contains(&id(8)));
    assert!(!heads.contains(&id(10)));

    let place = PlaceForest::from_claims(&admit(&claims, &cut), &Profile::place_forest())
        .into_parts()
        .0;
    assert!(matches!(place.parent_of(id(11)), Resolved::Known(Some(parent)) if parent == id(4)));
    let bigraph = Bigraph::read(&admit(&claims, &cut), &Profile::bigraph())
        .into_parts()
        .0;
    let higraph = Higraph::read(&admit(&claims, &cut), &Profile::higraph())
        .into_parts()
        .0;
    assert_eq!(bigraph.links().edges().len(), hyper.graph().edges().len());
    assert_eq!(higraph.intersection(id(5), id(7)), vec![id(11), id(12)]);
    let _ = ClaimGraph::from_claims(&claims, &graph);
}

#[test]
fn the_same_ledger_through_a_database_agrees() {
    let path = tempfile::tempdir().unwrap();
    let db = infinite_db::InfiniteDb::open(path.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claims(&session, mix_claims()).unwrap();
    db.commit(&session).unwrap();
    let cut = db.seal(Duration::from_secs(5)).unwrap();
    let stored = CutSource {
        cut: cut.clone(),
        scopes: None,
    }
    .load(&db)
    .unwrap();
    let from_db = simple_graph(&stored, &Profile::graph()).into_parts().0;
    let memory_cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let from_memory = simple_graph(&admit(&mix_claims(), &memory_cut), &Profile::graph())
        .into_parts()
        .0;
    assert_eq!(
        from_db.graph().edges().len(),
        from_memory.graph().edges().len()
    );
}

/// Goldens moved out of the removed SES stand-in example.
#[test]
fn mix_shape_goldens() {
    use infinite_db_reader::algo::components::weak_components;
    use infinite_db_reader::algo::traverse::dijkstra;
    use infinite_db_reader::combinator::{project, star_expand};
    use infinite_db_reader::family::graph::multi_graph;

    let claims = mix_claims();
    let here = cut();
    let admitted = admit(&claims, &here);
    let hyper = hyper::read_sealed(&admitted, &Profile::hypergraph());
    let systems = weak_components(&hyper).into_parts().0;
    let bigraph = Bigraph::read(&admitted, &Profile::bigraph());
    let building = project(
        &bigraph.map_ref(|view| view.forest().clone()),
        &bigraph.map_ref(|view| view.links().clone()),
        1,
    )
    .unwrap()
    .into_parts()
    .0
    .expect("place resolves");
    let higraph = Higraph::read(&admitted, &Profile::higraph());
    let expanded = star_expand(hyper.value().graph());
    let spokes: Vec<Claim> = expanded
        .graph
        .edges()
        .into_iter()
        .map(|edge| edge.claim.clone())
        .collect();
    let chain = multi_graph(&spokes, &Profile::multigraph());
    let distance = dijkstra(&chain, id(5));
    assert_eq!(systems.len(), 8);
    assert_eq!(building.edges().len(), 6);
    assert_eq!(
        higraph.value().intersection(id(5), id(7)),
        vec![id(11), id(12)]
    );
    assert_eq!(expanded.graph.nodes().len(), 14);
    assert_eq!(distance.get(&id(7)).copied(), Some(2));
}
