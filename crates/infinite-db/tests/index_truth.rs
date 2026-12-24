//! The reverse index and the chart agree with the claims they index: the
//! latest revision by stamp decides, and nothing else (D-050-73).

use std::time::Duration;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::{
    Claim, InfiniteDb, NodeId, OpenOptions, ReadView, ReverseIndex, RevisionId, SpaceId,
};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn claim(raw: u128, ends: impl IntoIterator<Item = u128>) -> Claim {
    Claim::new(id(raw), RevisionId::ZERO, SpaceId(1), Kind::new("link")).with_endpoints(
        ends.into_iter()
            .map(|end| Endpoint::new(Role::new("n"), id(end)))
            .collect(),
    )
}

fn incident(db: &InfiniteDb, node: u128, view: ReadView<'_>) -> Vec<NodeId> {
    db.incident(id(node), None, None, view)
        .unwrap()
        .into_iter()
        .map(|(claim, _)| claim)
        .collect()
}

/// A session stamps first and commits last. Its value is not the latest
/// (D-050-33), and the reverse index has to agree with the claim read.
#[test]
fn a_late_commit_with_an_older_stamp_does_not_move_an_edge_back() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let slow = db.open_session().unwrap();
    let fast = db.open_session().unwrap();
    db.assert_claim(&slow, claim(1, [10, 11])).unwrap();
    db.assert_claim(&fast, claim(1, [20, 21])).unwrap();
    db.commit(&fast).unwrap();
    assert_eq!(db.commit(&slow).unwrap().superseded, [id(1)]);

    let check = |db: &InfiniteDb| {
        let cut = db.seal(Duration::from_secs(10)).unwrap();
        for view in [ReadView::Live, ReadView::Sealed(&cut)] {
            let latest = db.fetch_latest(id(1), view).unwrap();
            assert_eq!(latest.endpoints()[0].node(), id(20));
            assert_eq!(incident(db, 20, view), [id(1)]);
            assert_eq!(incident(db, 10, view), []);
        }
    };
    check(&db);
    drop((slow, fast));
    drop(db);
    check(&InfiniteDb::open(dir.path()).unwrap());
}

fn key(bits: &[bool]) -> VectorKey {
    VectorKey::new(vec![Lane::from_bools(bits, true)])
}

fn place(raw: u128, container: u128, bits: &[bool]) -> Claim {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key(bits)));
    Claim::new(id(raw), RevisionId::ZERO, SpaceId(1), Kind::new(KIND_PLACE))
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("container"), id(container)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("child"), id(500)).with_polarity(Polarity::Head),
        ])
        .with_payload(payload)
}

const LEFT: [bool; 3] = [false, false, false];
const RIGHT: [bool; 3] = [true, true, true];

fn open_charted(path: &std::path::Path) -> InfiniteDb {
    let db = InfiniteDb::open(path).unwrap();
    for container in [1, 2] {
        let axes = vec![AxisSpec { max_bits: 8 }];
        db.inner()
            .catalog()
            .admit_chart(id(container), ChartSpec { axes })
            .unwrap();
    }
    db
}

/// Place 10 is in `cell` of `container`, or in no chart at all, in every
/// kind of read: live, at a cut, and at a cut that later writes left behind.
fn check_place(db: &InfiniteDb, wanted: Option<(u128, &[bool])>) {
    let cut = db.seal(Duration::from_secs(10)).unwrap();
    let session = db.open_session().unwrap();
    for container in [1, 2] {
        db.assert_claim(&session, place(90 + container, container, &LEFT))
            .unwrap();
    }
    db.commit(&session).unwrap();
    db.wait_indexes().unwrap();
    let everywhere = BoxQuery {
        lanes: vec![LaneSpan {
            lo_bits: 0,
            hi_bits: u64::MAX,
            len_bits: 1,
        }],
    };
    for view in [ReadView::Live, ReadView::Sealed(&cut)] {
        for container in [1, 2] {
            for cell in [&LEFT, &RIGHT] {
                let found = db.chart_cell(id(container), &key(cell), view).unwrap();
                let there = wanted == Some((container, &cell[..]));
                assert_eq!(
                    found.contains(&id(10)),
                    there,
                    "container {container} {cell:?} {view:?}"
                );
            }
            let found = db.chart_box(id(container), &everywhere, view).unwrap();
            let there = wanted.is_some_and(|(at, _)| at == container);
            assert_eq!(found.contains(&id(10)), there, "box {container} {view:?}");
        }
    }
}

#[test]
fn a_late_commit_with_an_older_stamp_does_not_move_a_place_back() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_charted(dir.path());
    let slow = db.open_session().unwrap();
    let fast = db.open_session().unwrap();
    db.assert_claim(&slow, place(10, 1, &LEFT)).unwrap();
    db.assert_claim(&fast, place(10, 1, &RIGHT)).unwrap();
    db.commit(&fast).unwrap();
    db.commit(&slow).unwrap();
    check_place(&db, Some((1, &RIGHT)));
}

#[test]
fn a_place_that_moves_to_another_container_leaves_the_first() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_charted(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, place(10, 1, &LEFT)).unwrap();
    db.commit(&session).unwrap();
    db.assert_claim(&session, place(10, 2, &LEFT)).unwrap();
    db.commit(&session).unwrap();
    check_place(&db, Some((2, &LEFT)));
}

#[test]
fn an_id_that_stops_being_a_place_leaves_the_chart() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_charted(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, place(10, 1, &LEFT)).unwrap();
    db.commit(&session).unwrap();
    db.assert_claim(&session, claim(10, [20, 21])).unwrap();
    db.commit(&session).unwrap();
    check_place(&db, None);
}

/// The cut taken before the move still has the place where it was.
#[test]
fn an_old_cut_keeps_a_moved_place_where_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_charted(dir.path());
    let session = db.open_session().unwrap();
    db.assert_claim(&session, place(10, 1, &LEFT)).unwrap();
    db.commit(&session).unwrap();
    let before = db.seal(Duration::from_secs(10)).unwrap();
    db.assert_claim(&session, place(10, 2, &RIGHT)).unwrap();
    db.commit(&session).unwrap();
    let at = |container, cell| {
        db.chart_cell(id(container), &key(cell), ReadView::Sealed(&before))
            .unwrap()
    };
    assert_eq!(at(1, &LEFT), [id(10)]);
    assert_eq!(at(2, &RIGHT), []);
}

/// The newer revision is of a kind the reverse index leaves out.
#[test]
fn a_late_commit_loses_to_a_kind_that_is_not_indexed() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        reverse_index: ReverseIndex::only(["link"]),
        ..OpenOptions::default()
    };
    let db = InfiniteDb::open_with(dir.path(), options).unwrap();
    let slow = db.open_session().unwrap();
    let fast = db.open_session().unwrap();
    db.assert_claim(&slow, claim(1, [10, 11])).unwrap();
    let other = Claim::new(id(1), RevisionId::ZERO, SpaceId(1), Kind::new("note"));
    db.assert_claim(&fast, other).unwrap();
    db.commit(&fast).unwrap();
    db.commit(&slow).unwrap();
    assert_eq!(incident(&db, 10, ReadView::Live), []);
}
