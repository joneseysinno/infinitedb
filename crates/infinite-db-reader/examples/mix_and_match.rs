//! One fixture, four readings, then a composition.
//!
//! ```text
//! cargo run -p infinite-db-reader --example mix_and_match --features higraph,chart,analytics
//! ```

use infinite_db::SealedCut;
use infinite_db::ids::{NodeId, RevisionId};
use infinite_db_reader::admit;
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

fn main() {
    let claims = mix_claims();
    let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let graph = simple_graph(&admit(&claims, &cut), &Profile::graph());
    let admitted = admit(&claims, &cut);
    let hyper = hyper::read_sealed(&admitted, &Profile::hypergraph());
    let bigraph = Bigraph::read(&admitted, &Profile::bigraph());
    let higraph = Higraph::read(&admitted, &Profile::higraph());
    let communities = constellations(&graph).into_parts().0;
    let systems = weak_components(&hyper).into_parts().0;
    println!(
        "simple edges {}  hyper edges {}  bigraph links {}  higraph intersection {}  communities {}  systems {}",
        graph.value().graph().edges().len(),
        hyper.value().graph().edges().len(),
        bigraph.value().links().edges().len(),
        higraph
            .value()
            .intersection(NodeId::from_raw(5), NodeId::from_raw(7))
            .len(),
        communities.len(),
        systems.len()
    );
    assert!(graph.value().graph().edges().len() < hyper.value().graph().edges().len());
    assert_eq!(
        higraph
            .value()
            .intersection(NodeId::from_raw(5), NodeId::from_raw(7)),
        vec![NodeId::from_raw(11), NodeId::from_raw(12)]
    );
    assert_eq!(
        forget_membership(higraph.value()).links().edges().len(),
        bigraph.value().links().edges().len()
    );
    let zoomed = project(
        &bigraph.map_ref(|view| view.forest().clone()),
        &bigraph.map_ref(|view| view.links().clone()),
        1,
    )
    .unwrap()
    .into_parts()
    .0
    .expect("resolved place");
    assert!(!zoomed.edges().is_empty() || bigraph.value().links().edges().is_empty());

    let inner = Bigraph::read(&admit(&inner_bigraph(), &cut), &Profile::bigraph());
    let composed = compose(
        &bigraph,
        &inner,
        &[Binding {
            site: 0,
            root: NodeId::from_raw(50),
        }],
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
