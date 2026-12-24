//! Families read on a branch (D-R7, SES feedback R-14).

use std::collections::BTreeSet;
use std::time::Duration;

use infinite_db::branch::BranchId;
use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, KIND_PLACE, Polarity};
use infinite_db::merge::MergeStrategy;
use infinite_db::{BranchView, Claim, InfiniteDb, Kind, NodeId, RevisionId, SealedCut, SpaceId};
use infinite_db_reader::cap::Enclosure;
use infinite_db_reader::combinator::difference;
use infinite_db_reader::compose::compose;
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::{
    Admitted, ClaimGraph, CutSource, EndScopeSource, Profile, ReaderError, SealCache,
};

const NODES: SpaceId = SpaceId(1);
const LINKS: SpaceId = SpaceId(2);

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn node(raw: u128) -> Claim {
    Claim::new(id(raw), RevisionId::ZERO, NODES, Kind::new("room"))
}

fn edge(raw: u128, kind: &str, from: (&str, u128), to: (&str, u128)) -> Claim {
    Claim::new(id(raw), RevisionId::ZERO, LINKS, Kind::new(kind))
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(from.0.into(), id(from.1)).with_polarity(Polarity::Tail),
            Endpoint::new(to.0.into(), id(to.1)).with_polarity(Polarity::Head),
        ])
}

fn place(raw: u128, parent: u128, child: u128) -> Claim {
    edge(raw, KIND_PLACE, ("container", parent), ("child", child))
}

fn member(raw: u128, blob: u128, of: u128) -> Claim {
    edge(raw, "member", ("blob", blob), ("member", of))
}

fn write(db: &InfiniteDb, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.assert_claims(&session, claims).unwrap();
    db.commit(&session).unwrap();
}

fn write_on(db: &InfiniteDb, branch: BranchId, claims: Vec<Claim>) -> BranchView {
    let mut session = db.open_branch_session(branch).unwrap();
    for claim in claims {
        session.assert_claim(claim).unwrap();
    }
    session.commit().unwrap();
    db.branch_view(branch).unwrap()
}

fn seal(db: &InfiniteDb) -> SealedCut {
    db.seal(Duration::from_secs(5)).unwrap()
}

fn on_main(db: &InfiniteDb) -> Admitted {
    let source = EndScopeSource {
        cut: seal(db),
        node_scopes: vec![NODES],
    };
    source.load(db).unwrap()
}

fn on(db: &InfiniteDb, view: &BranchView) -> Admitted {
    EndScopeSource::load_branch(db, view, &[NODES]).unwrap()
}

/// What a higraph over nodes 1 to 6 says, without revisions.
fn shape(claims: &Admitted) -> Vec<(u128, u128)> {
    let higraph = Higraph::read(claims, &Profile::higraph());
    let higraph = higraph.value();
    let pairs = (1..=6).flat_map(|a| (1..=6).map(move |b| (a, b)));
    pairs
        .filter(|(a, b)| a != b && higraph.encloses(id(*a), id(*b)))
        .collect()
}

/// A building (1) with rooms 2 and 3; zone 4 has room 2 as a member.
fn building() -> (tempfile::TempDir, InfiniteDb, BranchId) {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let mut claims: Vec<Claim> = (1..=5).map(node).collect();
    claims.extend([place(12, 1, 2), place(13, 1, 3), member(42, 4, 2)]);
    write(&db, claims);
    let branch = db
        .fork_branch("what if", BTreeSet::from([NODES, LINKS]))
        .unwrap();
    (dir, db, branch)
}

#[test]
fn a_higraph_reads_a_branch_as_main_reads_after_the_merge() {
    let (_dir, db, branch) = building();
    let untouched = db.branch_view(branch).unwrap();
    assert_eq!(shape(&on(&db, &untouched)), [(1, 2), (1, 3), (4, 2)]);

    // Room 3 moves into the zone, room 2 leaves it, room 5 goes, 6 is new.
    let view = write_on(
        &db,
        branch,
        vec![
            place(13, 4, 3),
            member(42, 4, 2).with_tombstone(true),
            node(5).with_tombstone(true),
            node(6),
            place(16, 1, 6),
        ],
    );
    let what_if = on(&db, &view);
    assert_eq!(shape(&what_if), [(1, 2), (1, 6), (4, 3)]);
    assert_eq!(shape(&on_main(&db)), [(1, 2), (1, 3), (4, 2)]);
    let ids = |claims: &Admitted| claims.iter().map(Claim::id).collect::<Vec<_>>();
    let rooms = ids(&CutSource::load_branch(&db, &view, &[NODES]));
    assert_eq!(rooms, [1, 2, 3, 4, 6].map(id));

    let merged = db
        .inner()
        .merge_branch(branch, MergeStrategy::Interactive)
        .unwrap();
    assert!(merged.conflicts.is_empty());
    let main = on_main(&db);
    assert_eq!(shape(&main), shape(&what_if));
    assert_eq!(ids(&main), ids(&what_if));
}

#[test]
fn a_branch_answer_is_not_taken_for_mains_or_for_an_older_one() {
    let (_dir, db, branch) = building();
    let graph = |claims: &Admitted| ClaimGraph::from_admitted(claims, &Profile::hypergraph());
    let fork = db.branch_view(branch).unwrap();
    let main = CutSource {
        cut: fork.base().clone(),
        scopes: Some(vec![NODES, LINKS]),
    };
    let main = graph(&main.load(&db).unwrap());
    let empty = graph(&on(&db, &fork));
    let first = write_on(&db, branch, vec![place(13, 4, 3)]);
    let first = graph(&on(&db, &first));
    let again = graph(&on(&db, &db.branch_view(branch).unwrap()));
    let second = write_on(&db, branch, vec![place(13, 1, 3)]);
    let second = graph(&on(&db, &second));

    // All five share main's cut at the fork.
    let states = [&main, &empty, &first, &second];
    let mut cache = SealCache::new(8);
    for (at, state) in states.iter().enumerate() {
        assert_eq!(state.cut().main(), fork.base());
        cache.insert("graph", 1, state.cut(), at);
    }
    for (at, state) in states.iter().enumerate() {
        assert_eq!(cache.get("graph", 1, state.cut()), Some(&at));
        for (other, with) in states.iter().enumerate() {
            let combined = difference(state, with);
            match at == other {
                true => assert!(combined.is_ok()),
                false => assert!(matches!(combined, Err(ReaderError::CutMismatch))),
            }
        }
    }
    assert!(difference(&first, &again).is_ok(), "the same state twice");
    assert_eq!(cache.get("graph", 1, fork.base()), Some(&0));
    assert_eq!(first.cut().branch(), Some(branch));
    assert_eq!(main.cut().branch(), None);
}

#[test]
fn composing_on_a_branch_keeps_what_the_branch_wrote() {
    let (_dir, db, branch) = building();
    let view = write_on(&db, branch, vec![node(6), place(16, 1, 6)]);
    let bigraph = Bigraph::read(&on(&db, &view), &Profile::bigraph());
    let (composed, report) = compose(&bigraph, &bigraph, &[]).split();
    assert!(!report.cut_mismatch);
    assert_eq!(composed.cut(), bigraph.cut());
    let nodes = |b: &Bigraph| b.forest().node_ids();
    assert_eq!(nodes(composed.value()), nodes(bigraph.value()));
    assert!(nodes(composed.value()).contains(&id(6)));
}
