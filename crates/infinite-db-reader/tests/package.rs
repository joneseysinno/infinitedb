//! Packages (D-R18, SES feedback R-12).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::{
    Claim, EngineError, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, RevisionId, SealedCut,
    SpaceId,
};
use infinite_db_reader::package::{Binding, OpenAt, PackageProfile, package};
use infinite_db_reader::standing::Step;
use infinite_db_reader::{ReaderError, Selector};

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn node(raw: u128, kind: &str) -> Claim {
    Claim::new(id(raw), RevisionId::ZERO, SpaceId(1), Kind::new(kind)).with_payload(vec![raw as u8])
}

fn link(raw: u128, kind: &str, ends: &[(&str, u128)]) -> Claim {
    node(raw, kind).with_endpoints(
        ends.iter()
            .map(|(role, node)| Endpoint::new((*role).into(), id(*node)))
            .collect(),
    )
}

fn commit(db: &InfiniteDb, claims: Vec<Claim>) -> Vec<RevisionId> {
    let session = db.open_session().unwrap();
    let revisions = db.assert_claims(&session, claims).unwrap();
    db.commit(&session).unwrap();
    revisions
}

fn cut(db: &InfiniteDb) -> SealedCut {
    db.seal(Duration::from_secs(5)).unwrap()
}

fn profile() -> PackageProfile {
    PackageProfile {
        follow: vec![
            Step::over("contains", "whole", "part"),
            Step::over("uses", "user", "used"),
        ],
        carry: vec![Step::over("done_by", "step", "role")],
        required: BTreeSet::from(["role".to_string()]),
    }
}

/// Workflow 1 has steps 2 and 3, and step 3 runs workflow 4, which has step
/// 5. Step 2 is done by role 50. Client 60 and rate 70 are the office's.
fn office(dir: &tempfile::TempDir) -> InfiniteDb {
    let db = InfiniteDb::open(dir.path()).unwrap();
    commit(
        &db,
        vec![
            node(1, "workflow"),
            node(2, "step"),
            node(3, "step"),
            node(4, "workflow"),
            node(5, "step"),
            node(50, "role"),
            node(60, "client"),
            node(70, "rate"),
            link(100, "contains", &[("whole", 1), ("part", 2), ("part", 3)]),
            link(101, "uses", &[("user", 3), ("used", 4)]),
            link(102, "contains", &[("whole", 4), ("part", 5)]),
            link(103, "done_by", &[("step", 2), ("role", 50)]),
            link(104, "for_client", &[("workflow", 1), ("client", 60)]),
            link(105, "rated", &[("role", 50), ("rate", 70)]),
            // Something else that uses workflow 4 is not dragged in.
            node(9, "step"),
            link(106, "uses", &[("user", 9), ("used", 4)]),
            // A loop: step 5 runs workflow 1 again.
            link(107, "uses", &[("user", 5), ("used", 1)]),
        ],
    );
    db
}

#[test]
fn a_package_holds_what_the_profile_follows_and_lists_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let db = office(&dir);
    let packed = package(&db, &[id(1)], &profile(), &cut(&db)).unwrap();
    let ids: Vec<u128> = packed.claims.iter().map(|c| c.id().raw()).collect();
    assert_eq!(ids, [1, 2, 3, 4, 5, 100, 101, 102, 103, 107]);
    assert_eq!(packed.open.len(), 1);
    let open = &packed.open[0];
    assert_eq!((open.claim, open.node), (id(103), id(50)));
    assert_eq!(open.at, OpenAt::End("role".into()));
    assert!(open.required);
    assert!(matches!(
        package(&db, &[id(999)], &profile(), &cut(&db)),
        Err(ReaderError::Missing(missing)) if missing == id(999)
    ));
}

#[test]
fn an_importer_binds_the_open_ends_and_reads_the_whole() {
    let (from, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let db = office(&from);
    let packed = package(&db, &[id(1)], &profile(), &cut(&db)).unwrap();
    let theirs = InfiniteDb::open(to.path()).unwrap();
    commit(&theirs, vec![node(500, "role")]);
    let binding = Binding {
        kind: "stands_for".into(),
        scope: SpaceId(1),
        open_role: "outside".into(),
        bound_role: "own".into(),
    };
    let refused = packed.bind(&BTreeMap::new(), &binding, || unreachable!());
    match refused {
        Err(ReaderError::Unbound(ends)) => assert_eq!(ends, packed.open),
        other => panic!("{other:?}"),
    }
    let bound = packed
        .bind(&BTreeMap::from([(id(50), id(500))]), &binding, || id(900))
        .unwrap();
    let batch = db.inner().export_batch(packed.claims.clone()).unwrap();
    theirs.inner().import_batch(batch).unwrap();
    commit(&theirs, bound);
    let there = |raw| theirs.fetch_latest(id(raw), ReadView::Live);
    assert_eq!(there(5).unwrap().payload(), [5]);
    assert!(there(60).is_none() && there(70).is_none() && there(50).is_none());
    let stands = there(900).unwrap();
    let ends: Vec<NodeId> = stands.endpoints().iter().map(Endpoint::node).collect();
    assert_eq!(ends, [id(50), id(500)]);
    // Packed again over there, it is the same package.
    let again = package(&theirs, &[id(1)], &profile(), &cut(&theirs)).unwrap();
    let ids = |claims: &[Claim]| claims.iter().map(Claim::id).collect::<Vec<_>>();
    assert_eq!(ids(&again.claims), ids(&packed.claims));
}

/// A pin inside the package brings the revision it names; one that points
/// outside is open with its revision.
#[test]
fn a_pinned_revision_travels_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let old = commit(&db, vec![node(2, "step"), node(50, "role")]);
    let pinned = |raw, kind, a: (&str, u128), b: (&str, u128), pin| {
        node(raw, kind).with_endpoints(vec![
            Endpoint::new(a.0.into(), id(a.1)),
            Endpoint::new(b.0.into(), id(b.1)).with_pin(Some(pin)),
        ])
    };
    commit(
        &db,
        vec![
            node(1, "workflow"),
            node(2, "step").with_payload(vec![99]),
            pinned(100, "contains", ("whole", 1), ("part", 2), old[0]),
            pinned(103, "done_by", ("step", 2), ("role", 50), old[1]),
        ],
    );
    let packed = package(&db, &[id(1)], &profile(), &cut(&db)).unwrap();
    let steps: Vec<&[u8]> = packed
        .claims
        .iter()
        .filter(|c| c.id() == id(2))
        .map(Claim::payload)
        .collect();
    assert_eq!(steps, [&[2u8][..], &[99u8][..]]);
    assert_eq!(packed.open[0].revision, Some(old[1]));
}

#[test]
fn a_kind_the_index_leaves_out_is_an_error_and_not_a_gap() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        reverse_index: infinite_db::ReverseIndex::except(["uses"]),
        ..OpenOptions::default()
    };
    let db = InfiniteDb::open_with(dir.path(), options).unwrap();
    commit(&db, vec![node(1, "workflow")]);
    let narrow = Selector::All(vec![Selector::Kind("uses".into()), Selector::ArityEq(2)]);
    let mut profile = profile();
    profile.follow[1].edge = narrow;
    assert!(matches!(
        package(&db, &[id(1)], &profile, &cut(&db)),
        Err(ReaderError::Engine(EngineError::KindNotIndexed { .. }))
    ));
}
