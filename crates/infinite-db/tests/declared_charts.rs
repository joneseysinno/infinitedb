//! D-050-57: charts are declared per container. A chart no recipe keeps is
//! built from its place claims when read, with the same answers.

use std::time::Duration;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::index_recipe::IndexRecipe;
use infinite_db::kind::{Directionality, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
use infinite_db_vkey::order::Order;
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};

fn key(bits: &[bool]) -> VectorKey {
    VectorKey::new(vec![Lane::from_bools(bits, true)])
}

fn place(id: u128, container: u128, child: u128, bits: &[bool]) -> Claim {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key(bits)));
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(KIND_PLACE),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), NodeId::from_raw(container))
            .with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), NodeId::from_raw(child)).with_polarity(Polarity::Head),
    ])
    .with_payload(payload)
}

fn commit(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    for claim in claims {
        db.assert_claim(&session, claim).unwrap();
    }
    db.commit(&session).unwrap();
    db.wait_indexes().unwrap();
}

/// Every chart answer for containers 1 and 2.
fn answers(db: &Database) -> Vec<String> {
    let region = BoxQuery {
        lanes: vec![LaneSpan {
            lo_bits: 0,
            hi_bits: u64::MAX,
            len_bits: 1,
        }],
    };
    let mut out = Vec::new();
    for container in [1u128, 2] {
        let c = NodeId::from_raw(container);
        for cell in [key(&[true]), key(&[true, false]), key(&[false])] {
            out.push(format!("{:?}", db.chart_cell(c, &cell)));
        }
        out.push(format!("{:?}", db.chart_box(c, &region)));
        out.push(format!("{:?}", db.chart_block_order(c, Order::Hilbert)));
    }
    out
}

#[test]
fn an_undeclared_chart_answers_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    for container in [1u128, 2] {
        db.catalog()
            .admit_chart(
                NodeId::from_raw(container),
                ChartSpec {
                    axes: vec![AxisSpec { max_bits: 8 }],
                },
            )
            .unwrap();
    }
    commit(
        &db,
        vec![
            place(10, 1, 110, &[true, false, true]),
            place(11, 1, 111, &[true, false, false]),
            place(12, 1, 112, &[false, true]),
            place(20, 2, 120, &[true, true]),
            place(21, 2, 121, &[false, false]),
        ],
    );
    let before = answers(&db);
    // The boxes hold every place, so the comparison is not of empty sets.
    assert!(
        before[3].contains("0000000a") && before[8].contains("00000014"),
        "{before:?}"
    );

    // Keep container 1's chart only.
    let session = db.open_session().unwrap();
    db.assert_claim(
        &session,
        IndexRecipe::new()
            .with_charts([NodeId::from_raw(1)])
            .claim(NodeId::from_raw(0xC0DE), SpaceId(99)),
    )
    .unwrap();
    db.commit(&session).unwrap();
    db.wait_index_plan(Duration::from_secs(30)).unwrap();
    assert!(db.chart_indexed(NodeId::from_raw(1)));
    assert!(!db.chart_indexed(NodeId::from_raw(2)));
    assert_eq!(answers(&db), before);

    // New places in both containers are found either way.
    commit(
        &db,
        vec![
            place(13, 1, 113, &[true, false]),
            place(22, 2, 122, &[true, false]),
        ],
    );
    let region = BoxQuery {
        lanes: vec![LaneSpan {
            lo_bits: 0,
            hi_bits: u64::MAX,
            len_bits: 1,
        }],
    };
    let c1 = db.chart_box(NodeId::from_raw(1), &region);
    let c2 = db.chart_box(NodeId::from_raw(2), &region);
    assert!(c1.contains(&NodeId::from_raw(13)), "{c1:?}");
    assert!(c2.contains(&NodeId::from_raw(22)), "{c2:?}");
}
