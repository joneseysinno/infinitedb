//! Cold build, incremental apply, zoom, and distributive expansion.
//!
//! Numbers are recorded, not gated (G-R-PERF). The default is 20_000 claims so
//! a debug-less `cargo bench` finishes; set `READER_SCALE` for a larger run.
//! F-SCALE's 10^6 is the same harness with that variable.
//!
//! Release, `READER_SCALE=1000000`, 2026-12-03: cold hypergraph 500_000 edges
//! in 4.10s; incremental apply of the same edges in 3.97s; zoom at depth 1
//! in 6.80s (500_000 edges); distributive page of 32 in 3.75ms.

use std::time::Instant;

use infinite_db::SealedCut;
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::tags::TagSet;
use infinite_db_reader::ATTACH_DISTRIBUTIVE;
use infinite_db_reader::admit;
use infinite_db_reader::combinator::project;
use infinite_db_reader::compose::expand_distributive;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::hyper;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::incremental::IncrementalGraph;
use infinite_db_reader::pool::DescentPool;
use infinite_db_reader::profile::Profile;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn main() {
    let n: u128 = std::env::var("READER_SCALE")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(20_000);
    let mut claims = Vec::with_capacity(n as usize);
    for i in 1..=n {
        let parent = ((i - 1) / 16) + n + 1;
        claims.push(
            Claim::new(
                id(i + n),
                RevisionId::legacy(1),
                SpaceId(1),
                Kind::new("place"),
            )
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("container"), id(parent)).with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("child"), id(i)).with_polarity(Polarity::Head),
            ]),
        );
        if i % 2 == 0 {
            claims.push(
                Claim::new(
                    id(i + n * 3),
                    RevisionId::legacy(1),
                    SpaceId(1),
                    Kind::new("link"),
                )
                .with_endpoints(vec![
                    Endpoint::new(Role::new("n"), id(i - 1)),
                    Endpoint::new(Role::new("n"), id(i)),
                ]),
            );
        }
    }
    let started = Instant::now();
    let hyper = hyper::read(&claims, &Profile::hypergraph());
    println!(
        "cold hypergraph  n={n}  edges={}  {:?}",
        hyper.graph().edges().len(),
        started.elapsed()
    );

    let mut incremental = IncrementalGraph::from_claims(Profile::hypergraph(), Vec::new());
    let started = Instant::now();
    for chunk in claims.chunks(1_024) {
        incremental.apply(chunk);
    }
    println!(
        "incremental apply  edges={}  {:?}",
        incremental.view().edges().len(),
        started.elapsed()
    );

    let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let admitted = admit(&claims, &cut);
    let forest = PlaceForest::from_claims(&admitted, &Profile::bigraph());
    let links = infinite_db_reader::claim_graph::ClaimGraph::from_admitted(
        &admitted,
        &Profile::hypergraph(),
    );
    let started = Instant::now();
    let zoomed = project(&forest, &links, 1)
        .expect("same cut")
        .into_parts()
        .0
        .expect("forest");
    println!(
        "zoom depth 1  edges={}  {:?}",
        zoomed.edges().len(),
        started.elapsed()
    );

    let profile = Profile::higraph();
    let mut sample: Vec<Claim> = claims.iter().take(128).cloned().collect();
    let blob = id(n + 1);
    for k in 1..=40 {
        sample.push(
            Claim::new(
                id(n * 5 + k),
                RevisionId::legacy(1),
                SpaceId(1),
                Kind::new("member"),
            )
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("blob"), blob).with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("part"), id(n * 6 + k)).with_polarity(Polarity::Head),
            ]),
        );
    }
    let edge = id(n * 5);
    let mut ends = vec![
        Endpoint::new(Role::new("n"), id(1)),
        Endpoint::new(Role::new("n"), blob),
    ];
    let mut tags = TagSet::new();
    tags.insert(profile.attachment_tag, ATTACH_DISTRIBUTIVE);
    ends[1] = ends[1].clone().with_tags(tags);
    sample.push(
        Claim::new(edge, RevisionId::legacy(1), SpaceId(1), Kind::new("link")).with_endpoints(ends),
    );
    let view = Higraph::read(&admit(&sample, &cut), &profile);
    let started = Instant::now();
    let (page, _) = expand_distributive(view.value(), edge, 32, 0, &DescentPool::with_limit(4));
    println!("distributive page  {}  {:?}", page.len(), started.elapsed());
}
