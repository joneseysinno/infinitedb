//! Stand-in for the SES2027 read shapes.
//!
//! G-R-SES is still open: the five shapes below are Appendix B of the readers
//! plan, not an official SES domain list. Each one is a profile or a combinator.

use infinite_db::SealedCut;
use infinite_db::ids::{NodeId, RevisionId};
use infinite_db_reader::algo::components::weak_components;
use infinite_db_reader::algo::traverse::dijkstra;
use infinite_db_reader::cap::Nodes;
use infinite_db_reader::combinator::{forget_membership, project, star_expand};
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::graph::multi_graph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::fixture::mix_claims;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::admit;

fn main() {
    let claims = mix_claims();
    let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let started = std::time::Instant::now();

    let hyper = hyper::read(&claims, &Profile::hypergraph());
    let systems = weak_components(&hyper, &cut).into_parts().0;
    assert!(!systems.is_empty());

    let bigraph = Bigraph::read(&admit(&claims, &cut), &Profile::bigraph())
        .into_parts()
        .0;
    let building = project(bigraph.forest(), bigraph.links(), 1, &cut)
        .into_parts()
        .0
        .expect("place resolves");
    assert!(building.edges().len() <= bigraph.links().edges().len());

    let higraph = Higraph::read(&admit(&claims, &cut), &Profile::higraph())
        .into_parts()
        .0;
    assert_eq!(
        higraph.intersection(NodeId::from_raw(5), NodeId::from_raw(7)),
        vec![NodeId::from_raw(11), NodeId::from_raw(12)]
    );

    let forgotten = forget_membership(&higraph);
    assert_eq!(
        forgotten.links().edges().len(),
        bigraph.links().edges().len()
    );
    assert_eq!(
        forgotten.forest().parent_candidates(NodeId::from_raw(11)),
        bigraph.forest().parent_candidates(NodeId::from_raw(11))
    );

    let expanded = star_expand(hyper.graph());
    let spokes: Vec<_> = expanded
        .graph
        .edges()
        .into_iter()
        .map(|edge| edge.claim.clone())
        .collect();
    let chain = multi_graph(&spokes, &Profile::multigraph());
    let distance = dijkstra(&chain, NodeId::from_raw(5));
    assert_eq!(systems.len(), 8);
    assert_eq!(building.edges().len(), 6);
    assert_eq!(expanded.graph.nodes().len(), 14);
    assert_eq!(distance.get(&NodeId::from_raw(7)).copied(), Some(2));
    println!("appendix shapes in {:?}", started.elapsed());
    println!(
        "G-R-SES open; appendix shapes: {} systems, {} zoomed edges, intersection {}, star nodes {}",
        systems.len(),
        building.edges().len(),
        higraph
            .intersection(NodeId::from_raw(5), NodeId::from_raw(7))
            .len(),
        expanded.graph.nodes().len()
    );
}
