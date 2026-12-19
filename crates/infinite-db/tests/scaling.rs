//! 0.5 scenarios (f) and (g). Ratios against 0.4.1 are not computed here:
//! `docs/baseline_0.4.1.md` never recorded a denominator (D-050-17).

use std::sync::{Arc, Barrier};
use std::thread;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::validate::encode_place_lanes;
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;

fn place(id: u128, child: u128) -> Claim {
    let bit = id % 2 == 0;
    let key = VectorKey::new(vec![Lane::from_bools(&[bit, !bit, bit], true)]);
    let mut payload = encode_place_lanes(Some(1));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key));
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(KIND_PLACE),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), NodeId::from_raw(child)).with_polarity(Polarity::Head),
    ])
    .with_payload(payload)
}

fn admit(db: &Database) {
    db.catalog()
        .admit_chart(
            NodeId::from_raw(1),
            ChartSpec {
                axes: vec![AxisSpec { max_bits: 8 }],
            },
        )
        .unwrap();
}

fn commit(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.wait_indexes().unwrap();
}

/// (f) N sessions assert place claims into one container.
#[test]
fn n_sessions_place_into_one_container() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    admit(&db);
    let sessions = 8usize;
    let each = 16usize;
    let gate = Arc::new(Barrier::new(sessions));
    let mut joins = Vec::new();
    for session_index in 0..sessions {
        let db = Arc::clone(&db);
        let gate = Arc::clone(&gate);
        joins.push(thread::spawn(move || {
            let claims: Vec<_> = (0..each)
                .map(|item| {
                    let id = 10 + (session_index * each + item) as u128;
                    place(id, 10_000 + id)
                })
                .collect();
            gate.wait();
            commit(&db, claims);
        }));
    }
    for join in joins {
        join.join().unwrap();
    }
    assert_eq!(db.query(SpaceId(1)).len(), sessions * each);
    let cell = VectorKey::new(vec![Lane::from_bools(&[true], false)]);
    assert!(!db.chart_cell(NodeId::from_raw(1), &cell).is_empty());
}

/// (g) Re-place a subtree in one commit while readers run.
#[test]
fn re_place_subtree_while_readers_run() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    admit(&db);
    let count = 1024u128;
    commit(&db, (1..=count).map(|id| place(id, 20_000 + id)).collect());
    let reader_db = Arc::clone(&db);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let reader = thread::spawn(move || {
        let cell = VectorKey::new(vec![Lane::from_bools(&[true], false)]);
        while !stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
            let hits = reader_db.chart_cell(NodeId::from_raw(1), &cell);
            assert!(hits.windows(2).all(|pair| pair[0] <= pair[1]));
        }
    });
    commit(&db, (1..=count).map(|id| place(id, 30_000 + id)).collect());
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    reader.join().unwrap();
    assert_eq!(db.claims_for(NodeId::from_raw(1)).len(), 2);
    assert_eq!(db.query(SpaceId(1)).len(), count as usize);
    assert_eq!(db.query_revisions(SpaceId(1)).len(), count as usize * 2);
}
