//! Review probes from READERS_REVIEW round 2.
//!
//! P1 and P2 are compile-fail cases in `tests/ui`. P3, P4, and P9 stay green
//! here. P5–P8 are the defects that round 2 proved.

use std::collections::BTreeMap;
use std::time::Duration;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::{Claim, Endpoint};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, KIND_CHART, Kind, Polarity, Role};
use infinite_db::tags::TagSet;
use infinite_db::{InfiniteDb, SealedCut};
use infinite_db_reader::algo::flow::flow_vectors;
use infinite_db_reader::algo::traverse::{dijkstra, distances};
use infinite_db_reader::cap::Enclosure;
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::combinator::project;
use infinite_db_reader::compose::compose;
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::chart::ChartView;
use infinite_db_reader::family::graph::simple_graph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::incremental::IncrementalGraph;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::registry::RegistryError;
use infinite_db_reader::{ReaderError, TagRegistry, admit};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn cut_at(revision: u64) -> SealedCut {
    SealedCut::at_ceiling(RevisionId::legacy(revision))
}

fn link(edge: u128, left: u128, right: u128, revision: u64) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(revision),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_endpoints(vec![
        Endpoint::new(Role::new("n"), id(left)),
        Endpoint::new(Role::new("n"), id(right)),
    ])
}

fn arrow(edge: u128, tail: u128, head: u128) -> Claim {
    Claim::new(
        id(edge),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("link"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("tail"), id(tail)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("head"), id(head)).with_polarity(Polarity::Head),
    ])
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

/// P3. A heavier direct edge loses to the cheaper two-hop path, at the input's cut.
#[test]
fn p3_weighted_distance_inherits_the_input_cut() {
    let profile = Profile::digraph();
    let mut direct = arrow(1, 1, 3);
    let mut tags = TagSet::new();
    tags.insert(profile.weight_tag, 10);
    direct = direct.with_tags(tags);
    let mut hop = arrow(2, 1, 2);
    let mut light = TagSet::new();
    light.insert(profile.weight_tag, 1);
    hop = hop.with_tags(light.clone());
    let second = arrow(3, 2, 3).with_tags(light);
    let claims = [direct, hop, second];
    let here = cut_at(1);
    let view = simple_graph(&admit(&claims, &here), &profile);
    assert_eq!(dijkstra(view.value(), id(1))[&id(3)], 2);
    let sealed = distances(&view, id(1));
    assert_eq!(sealed.cut(), &here);
    assert_eq!(sealed.value()[&id(3)], 2);
}

/// P4. An edge between two children of one root drops when zoom lifts them together.
#[test]
fn p4_zoom_drops_an_interior_edge() {
    let claims = [place(1, 1, 2), place(2, 1, 3), link(10, 2, 3, 1)];
    let here = cut_at(1);
    let admitted = admit(&claims, &here);
    let forest = PlaceForest::from_claims(&admitted, &Profile::bigraph());
    let links = ClaimGraph::from_admitted(&admitted, &Profile::hypergraph());
    let zoomed = project(&forest, &links, 0)
        .unwrap()
        .into_parts()
        .0
        .expect("forest");
    assert!(
        zoomed.edges().is_empty(),
        "siblings under one root are interior"
    );
}

/// P5. Lane widths 31, 32, 40, 63, and 64 keep the sign and the magnitude.
#[test]
fn p5_wide_lanes_keep_their_sign() {
    for bits in [31u16, 32, 40, 63, 64] {
        let delta = wide_delta(bits);
        let expected = (1i128 << (bits - 1)) - 1;
        assert_eq!(
            i128::from(delta),
            expected,
            "{bits}-bit head 10..0 minus tail 0..01"
        );
        assert!(delta > 0, "{bits}-bit delta must stay positive");
    }
}

fn wide_delta(bits: u16) -> i64 {
    let mut tail = vec![false; usize::from(bits)];
    let mut head = vec![false; usize::from(bits)];
    tail[usize::from(bits - 1)] = true;
    head[0] = true;
    let claims = vec![
        chart(1, bits),
        placed(20, 1, 2, &tail),
        placed(21, 1, 3, &head),
        arrow(10, 2, 3),
    ];
    let admitted = admit(&claims, &cut_at(1));
    let profile = Profile::digraph();
    let flows = flow_vectors(
        &ClaimGraph::from_admitted(&admitted, &profile),
        &PlaceForest::from_claims(&admitted, &profile),
        &ChartView::from_admitted(&admitted, &profile),
    )
    .unwrap()
    .into_parts()
    .0;
    assert_eq!(flows.len(), 1, "{bits}-bit chart produced no flow");
    flows[0].delta[0]
}

fn chart(container: u128, bits: u16) -> Claim {
    Claim::new(
        id(container + 1000),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new(KIND_CHART),
    )
    .with_endpoints(vec![Endpoint::new(Role::new("chart"), id(container))])
    .with_payload(
        ChartSpec {
            axes: vec![AxisSpec { max_bits: bits }],
        }
        .encode(),
    )
}

fn placed(edge: u128, parent: u128, child: u128, bits: &[bool]) -> Claim {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
    payload.extend(infinite_db_vkey::codec::encode(&VectorKey::new(vec![
        Lane::from_bools(bits, true),
    ])));
    place(edge, parent, child).with_payload(payload)
}

/// P6. `blob`/`part` on a neutral member claim is an enclosure. Unknown roles are reported.
#[test]
fn p6_undirected_membership_is_oriented_or_reported() {
    let member = Claim::new(
        id(1),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("member"),
    )
    .with_endpoints(vec![
        Endpoint::new(Role::new("blob"), id(8)),
        Endpoint::new(Role::new("part"), id(9)),
    ]);
    let shape = Higraph::read(&admit(&[member], &cut_at(1)), &Profile::higraph());
    assert!(shape.value().encloses(id(8), id(9)));
    assert!(shape.value().enclosure_report().unoriented.is_empty());

    let unknown = Claim::new(
        id(2),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("member"),
    )
    .with_endpoints(vec![
        Endpoint::new(Role::new("left"), id(8)),
        Endpoint::new(Role::new("right"), id(9)),
    ]);
    let shape = Higraph::read(&admit(&[unknown], &cut_at(1)), &Profile::higraph());
    assert!(!shape.value().encloses(id(8), id(9)));
    assert_eq!(shape.value().enclosure_report().unoriented, vec![id(2)]);
}

/// P7. Two writers of one namespace keep disjoint names, and a shared id is an error.
#[test]
fn p7_reload_unions_writers_and_reports_aliasing() {
    let start = 0x0600_0000;
    let end = start + 4096;
    let (left_name, right_name) = colliding_names(start, end);
    let mut left = TagRegistry::with_reader_namespace();
    left.register_namespace("app", start, end).unwrap();
    left.register("app", &left_name).unwrap();
    let mut right = TagRegistry::with_reader_namespace();
    right.register_namespace("app", start, end).unwrap();
    right.register("app", &right_name).unwrap();
    let mut claims = namespace_claims(&left, 1);
    claims.extend(namespace_claims(&right, 2));
    let err = TagRegistry::from_claims(&claims).unwrap_err();
    assert!(
        matches!(err, RegistryError::IdCollision { .. }),
        "aliased names must not reload as Ok, got {err:?}"
    );

    let mut alpha = TagRegistry::with_reader_namespace();
    alpha.register_namespace("app", start, end).unwrap();
    let wall = alpha.register("app", "wall").unwrap();
    let mut beta = TagRegistry::with_reader_namespace();
    beta.register_namespace("app", start, end).unwrap();
    let slab = beta.register("app", "slab").unwrap();
    let mut disjoint = namespace_claims(&alpha, 1);
    disjoint.extend(namespace_claims(&beta, 2));
    let mut loaded = TagRegistry::from_claims(&disjoint).unwrap();
    assert_eq!(loaded.register("app", "wall").unwrap(), wall);
    assert_eq!(loaded.register("app", "slab").unwrap(), slab);
}

fn colliding_names(start: u32, end: u32) -> (String, String) {
    let mut registry = TagRegistry::with_reader_namespace();
    registry.register_namespace("app", start, end).unwrap();
    let mut seen: BTreeMap<infinite_db::tags::TagId, String> = BTreeMap::new();
    for index in 0..20_000 {
        let name = format!("n{index}");
        match registry.register("app", &name) {
            Ok(id) => {
                seen.insert(id, name);
            }
            Err(RegistryError::IdCollision { name, id, .. }) => {
                return (seen.remove(&id).expect("first name"), name);
            }
            Err(err) => panic!("unexpected {err}"),
        }
    }
    panic!("no collision in 20000 names");
}

fn namespace_claims(registry: &TagRegistry, revision: u64) -> Vec<Claim> {
    registry
        .to_claims(SpaceId(1))
        .into_iter()
        .filter(|claim| claim.payload().windows(3).any(|window| window == b"app"))
        .map(|claim| claim.at_revision(RevisionId::legacy(revision)))
        .collect()
}

/// P8. A truncated save bootstraps. An old-format tear in either order matches a cold build.
#[test]
fn p8_torn_saves_do_not_drop_claims() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claims(&session, vec![link(1, 1, 2, 1), link(2, 2, 3, 1)])
        .unwrap();
    db.commit(&session).unwrap();
    let here = db.seal(Duration::from_secs(5)).unwrap();
    let cursor = dir.path().join("cursor.bin");
    std::fs::write(&cursor, b"IDR1\x01\x00").unwrap();
    let resumed = IncrementalGraph::resume(&db, Profile::hypergraph(), &cursor, &here).unwrap();
    let cold = IncrementalGraph::bootstrap(&db, Profile::hypergraph(), &here).unwrap();
    assert_eq!(resumed.bootstraps(), 1, "a truncated file must bootstrap");
    assert_eq!(edge_ids(&resumed), edge_ids(&cold));
    assert!(edge_ids(&resumed).contains(&id(2)));
    drop(db);

    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, link(1, 1, 2, 1)).unwrap();
    db.commit(&session).unwrap();
    let early_cut = db.seal(Duration::from_secs(5)).unwrap();
    let early_view = IncrementalGraph::bootstrap(&db, Profile::hypergraph(), &early_cut).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, link(2, 2, 3, 1)).unwrap();
    db.commit(&session).unwrap();
    let here = db.seal(Duration::from_secs(5)).unwrap();
    let late = IncrementalGraph::bootstrap(&db, Profile::hypergraph(), &here).unwrap();
    let cold = IncrementalGraph::bootstrap(&db, Profile::hypergraph(), &here).unwrap();
    write_old_pair(
        &dir.path().join("reverse.bin"),
        early_view.cursor(),
        &late.claims(),
    );
    let reverse = IncrementalGraph::resume(
        &db,
        Profile::hypergraph(),
        &dir.path().join("reverse.bin"),
        &here,
    )
    .unwrap();
    assert_eq!(edge_ids(&reverse), edge_ids(&cold));

    write_old_pair(
        &dir.path().join("forward.bin"),
        late.cursor(),
        &early_view.claims(),
    );
    let forward = IncrementalGraph::resume(
        &db,
        Profile::hypergraph(),
        &dir.path().join("forward.bin"),
        &here,
    )
    .unwrap();
    assert_eq!(
        edge_ids(&forward),
        edge_ids(&cold),
        "a newer cursor beside an older lattice must not drop edge 2"
    );
    assert_eq!(forward.bootstraps(), 0);
}

fn write_old_pair(
    path: &std::path::Path,
    cursor: &infinite_db::session::VersionVector,
    claims: &[Claim],
) {
    infinite_db::reader_sdk::FeedConsumer::new(cursor.clone())
        .save_cursor(path)
        .unwrap();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(claims.len() as u32).to_le_bytes());
    for claim in claims {
        let encoded = infinite_db::claim_codec::encode_claim(claim);
        bytes.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&encoded);
    }
    let name = path.file_name().unwrap().to_string_lossy();
    std::fs::write(path.with_file_name(format!("{name}.lattice")), bytes).unwrap();
}

fn edge_ids(view: &IncrementalGraph) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = view
        .view()
        .edges()
        .into_iter()
        .map(|edge| edge.id)
        .collect();
    ids.sort();
    ids
}

/// P9. Composition of two cuts reports the mismatch and does not relabel the outer cut.
#[test]
fn p9_compose_reports_a_cut_mismatch() {
    let profile = Profile::bigraph();
    let claims = [place(1, 1, 2)];
    let low = Bigraph::read(&admit(&claims, &cut_at(1)), &profile);
    let high = Bigraph::read(&admit(&claims, &cut_at(2)), &profile);
    let (view, report) = compose(&low, &high, &[]).split();
    assert!(report.cut_mismatch);
    assert_eq!(view.cut(), low.cut());
}

/// A span below 2^12 is refused. The reader preset is already wider.
#[test]
fn a_narrow_namespace_is_refused() {
    let mut registry = TagRegistry::with_reader_namespace();
    let err = registry
        .register_namespace("app", 0x0700_0000, 0x0700_0100)
        .unwrap_err();
    assert!(matches!(err, RegistryError::NarrowSpan { span: 256, .. }));
    assert!(matches!(
        ReaderError::Registry(err),
        ReaderError::Registry(RegistryError::NarrowSpan { .. })
    ));
}
