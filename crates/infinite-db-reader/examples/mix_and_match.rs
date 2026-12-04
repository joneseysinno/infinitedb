//! One fixture, four readings, then a composition.
//!
//! ```text
//! cargo run -p infinite-db-reader --example mix_and_match --features higraph,chart,analytics
//! ```

use infinite_db::SealedCut;
use infinite_db::ids::{NodeId, RevisionId};
use infinite_db_reader::algo::analytics::constellations;
use infinite_db_reader::algo::components::weak_components;
use infinite_db_reader::cap::{Containment, Interface};
use infinite_db_reader::combinator::{forget_membership, project};
use infinite_db_reader::compose::{Binding, compose};
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::graph::simple_graph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::fixture::{inner_bigraph, mix_claims};
use infinite_db_reader::mono::Resolved;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::admit;

fn main() {
    let claims = mix_claims();
    let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let graph = simple_graph(&admit(&claims, &cut), &Profile::graph())
        .into_parts()
        .0;
    let hyper = hyper::read(&claims, &Profile::hypergraph());
    let bigraph = Bigraph::read(&admit(&claims, &cut), &Profile::bigraph())
        .into_parts()
        .0;
    let higraph = Higraph::read(&admit(&claims, &cut), &Profile::higraph())
        .into_parts()
        .0;
    let communities = constellations(&graph, &cut).into_parts().0;
    let systems = weak_components(&hyper, &cut).into_parts().0;
    println!(
        "simple edges {}  hyper edges {}  bigraph links {}  higraph intersection {}  communities {}  systems {}",
        graph.graph().edges().len(),
        hyper.graph().edges().len(),
        bigraph.links().edges().len(),
        higraph
            .intersection(NodeId::from_raw(5), NodeId::from_raw(7))
            .len(),
        communities.len(),
        systems.len()
    );
    assert!(graph.graph().edges().len() < hyper.graph().edges().len());
    assert_eq!(
        higraph.intersection(NodeId::from_raw(5), NodeId::from_raw(7)),
        vec![NodeId::from_raw(11), NodeId::from_raw(12)]
    );
    assert_eq!(
        forget_membership(&higraph).links().edges().len(),
        bigraph.links().edges().len()
    );
    let zoomed = project(bigraph.forest(), bigraph.links(), 1, &cut)
        .into_parts()
        .0
        .expect("resolved place");
    assert!(!zoomed.edges().is_empty() || bigraph.links().edges().is_empty());

    let inner = Bigraph::read(&admit(&inner_bigraph(), &cut), &Profile::bigraph())
        .into_parts()
        .0;
    let composed = compose(
        &bigraph,
        &inner,
        &[Binding {
            site: 0,
            root: NodeId::from_raw(50),
        }],
        &cut,
    )
    .into_parts()
    .0;
    assert!(composed.1.clashes.is_empty(), "{:?}", composed.1);
    assert!(matches!(
        composed.0.parent_of(NodeId::from_raw(51)),
        Resolved::Known(Some(parent)) if parent == NodeId::from_raw(50)
    ));
    let _ = composed.0.sites();
}
