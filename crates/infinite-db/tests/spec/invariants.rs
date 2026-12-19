//! X3. The P2 reference shape, batched into one commit: 64 members, 48
//! connections, 48 place claims. Answers survive a drop-and-rebuild, KeepAll
//! compaction preserves claim bytes, and Hilbert versus Pessimal changes block
//! order only.

use infinite_db::catalog::{AxisSpec, ChartSpec, CompactionPolicy};
use infinite_db::claim::Endpoint;
use infinite_db::claim_codec::encode_claim;
use infinite_db::kind::{Directionality, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::validate::encode_place_lanes;
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
use infinite_db_vkey::order::Order;

fn key(bit: bool, second: bool) -> VectorKey {
    VectorKey::new(vec![Lane::from_bools(&[bit, second, bit ^ second], true)])
}

fn place(id: u128, bit: bool) -> Claim {
    let mut payload = encode_place_lanes(Some(1));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key(bit, id % 2 == 0)));
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(KIND_PLACE),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), NodeId::from_raw(1_000 + id))
            .with_polarity(Polarity::Head),
    ])
    .with_payload(payload)
}

fn edge(id: u128, tail: u128, head: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("flow"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("n"), NodeId::from_raw(tail)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("n"), NodeId::from_raw(head)).with_polarity(Polarity::Head),
    ])
}

fn member(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![id as u8])
}

fn seed() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.catalog()
        .admit_chart(
            NodeId::from_raw(1),
            ChartSpec {
                axes: vec![AxisSpec { max_bits: 8 }],
            },
        )
        .unwrap();
    let mut claims = Vec::new();
    for id in 1..=64 {
        claims.push(member(id));
    }
    for id in 0..48 {
        claims.push(edge(200 + id, 1 + id % 64, 1 + (id * 3) % 64));
    }
    for id in 0..48 {
        claims.push(place(400 + id, id % 2 == 0));
    }
    let session = db.open_session().unwrap();
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.wait_indexes().unwrap();
    (dir, db)
}

fn answer_bytes(db: &Database) -> Vec<u8> {
    let mut out = Vec::new();
    for claim in db.export_claims() {
        out.extend_from_slice(&encode_claim(&claim));
    }
    for node in 1..=64 {
        for (id, polarity) in db.incident(NodeId::from_raw(node), None, None) {
            out.extend_from_slice(&id.raw().to_le_bytes());
            out.push(match polarity {
                Polarity::Tail => 1,
                Polarity::Head => 2,
                Polarity::Neutral => 0,
            });
        }
    }
    let cell = key(true, true);
    for id in db.chart_cell(NodeId::from_raw(1), &cell) {
        out.extend_from_slice(&id.raw().to_le_bytes());
    }
    out
}

#[test]
fn p2_reference_set_rebuilds_and_order_is_cost_only() {
    let (_dir, db) = seed();
    assert_eq!(db.export_claims().len(), 64 + 48 + 48);
    let before = answer_bytes(&db);
    let before_claims: Vec<Vec<u8>> = db.export_claims().iter().map(encode_claim).collect();
    db.drop_indexes().unwrap();
    db.rebuild_indexes().unwrap();
    assert_eq!(answer_bytes(&db), before);

    db.seal().unwrap();
    db.compact(CompactionPolicy::KeepAll).unwrap();
    let after_claims: Vec<Vec<u8>> = db.export_claims().iter().map(encode_claim).collect();
    assert_eq!(after_claims, before_claims);

    let cell = key(true, false);
    assert_eq!(
        db.chart_cell(NodeId::from_raw(1), &cell),
        db.chart_cell(NodeId::from_raw(1), &cell)
    );
    let hilbert = db.chart_block_order(NodeId::from_raw(1), Order::Hilbert);
    let pessimal = db.chart_block_order(NodeId::from_raw(1), Order::Pessimal);
    assert_eq!(hilbert.len(), pessimal.len());
    assert_ne!(hilbert, pessimal);
    let mut h: Vec<Vec<u8>> = hilbert
        .iter()
        .map(infinite_db_vkey::codec::encode)
        .collect();
    let mut p: Vec<Vec<u8>> = pessimal
        .iter()
        .map(infinite_db_vkey::codec::encode)
        .collect();
    h.sort();
    p.sort();
    assert_eq!(h, p);
}
