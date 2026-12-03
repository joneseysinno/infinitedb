//! G4. A selective chart cell, and a cell with no hits, answer from the
//! maintained trie. Rebuilding a trie over the container on every query is
//! what made the castle cell take minutes.

use std::time::Instant;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;

fn bits(value: u16) -> Vec<bool> {
    (0..8)
        .rev()
        .map(|shift| ((value >> shift) & 1) == 1)
        .collect()
}

fn key(xs: u16, ys: u16, zs: u16) -> VectorKey {
    VectorKey::new(vec![
        Lane::from_bools(&bits(xs), true),
        Lane::from_bools(&bits(ys), true),
        Lane::from_bools(&bits(zs), true),
    ])
}

fn payload(point: &VectorKey) -> Vec<u8> {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(3));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(point));
    payload
}

fn place(id: u128, point: &VectorKey) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(KIND_PLACE),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), NodeId::from_raw(id + 10_000))
            .with_polarity(Polarity::Head),
    ])
    .with_payload(payload(point))
}

#[test]
fn a_selective_cell_and_an_empty_cell_answer_within_ten_milliseconds() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.catalog()
        .admit_chart(
            NodeId::from_raw(1),
            ChartSpec {
                axes: vec![
                    AxisSpec { max_bits: 8 },
                    AxisSpec { max_bits: 8 },
                    AxisSpec { max_bits: 8 },
                ],
            },
        )
        .unwrap();
    let session = db.open_session().unwrap();
    let mut claims = Vec::with_capacity(4_096);
    for index in 0..4_096u128 {
        let point = if index % 8 == 0 {
            key(0, 0, 0)
        } else {
            key(
                (index as u16) % 200,
                (index as u16) / 3,
                (index as u16) % 17 + 1,
            )
        };
        claims.push(place(index + 1, &point));
    }
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();

    let selective = key(0, 0, 0);
    // Commit returns before derivation finishes. Wait so the timer covers
    // the query, not the catch-up. Live reads do not wait on their own.
    db.wait_indexes().unwrap();
    let started = Instant::now();
    let hits = db.chart_cell(NodeId::from_raw(1), &selective);
    let selective_elapsed = started.elapsed();
    assert!(!hits.is_empty());
    assert!(
        selective_elapsed.as_millis() < 10,
        "selective cell took {selective_elapsed:?}"
    );

    let empty = key(255, 255, 255);
    let started = Instant::now();
    let none = db.chart_cell(NodeId::from_raw(1), &empty);
    let empty_elapsed = started.elapsed();
    assert!(none.is_empty());
    assert!(
        empty_elapsed.as_millis() < 10,
        "empty cell took {empty_elapsed:?}"
    );
}
