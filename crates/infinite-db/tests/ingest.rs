//! D-050-55: `Database::ingest` streams claims on parallel lanes within a
//! byte budget, keeps one id's revisions in order, and stops on the first
//! error with every committed batch intact.

use std::time::Duration;

use infinite_db::{Claim, Database, IngestOptions, Kind, NodeId, OpenOptions, ReadView, SpaceId};

fn member(id: u128, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        infinite_db::RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(payload)
}

fn id(i: u128) -> u128 {
    i.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835)
}

fn payload_of(db: &Database, i: u128) -> Option<Vec<u8>> {
    db.fetch_latest(NodeId::from_raw(id(i)), ReadView::Live)
        .map(|c| c.payload().to_vec())
}

#[test]
fn every_claim_arrives_and_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let n = 20_000u128;
    {
        let db = Database::open(dir.path()).unwrap();
        let report = db
            .ingest(
                (0..n).map(|i| member(id(i), i.to_le_bytes().to_vec())),
                IngestOptions {
                    lanes: 4,
                    ..IngestOptions::default()
                },
            )
            .unwrap();
        assert_eq!(report.claims, n as u64);
        assert_eq!(report.lanes, 4);
        assert!(report.commits >= 4, "{report:?}");
    }
    let db = Database::open(dir.path()).unwrap();
    for i in 0..n {
        assert_eq!(
            payload_of(&db, i),
            Some(i.to_le_bytes().to_vec()),
            "claim {i}"
        );
    }
}

#[test]
fn revisions_of_one_id_keep_the_order_they_were_given() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    // 200 ids, each written 50 times, interleaved; tiny batches so the
    // revisions of one id spread over many commits.
    let claims = (0..50u8).flat_map(|round| (0..200u128).map(move |i| member(id(i), vec![round])));
    db.ingest(
        claims,
        IngestOptions {
            lanes: 4,
            max_batch_claims: 7,
            ..IngestOptions::default()
        },
    )
    .unwrap();
    for i in 0..200 {
        assert_eq!(payload_of(&db, i), Some(vec![49]), "id {i}");
    }
}

#[test]
fn claims_in_flight_stay_within_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let limit = 64 << 10;
    let report = db
        .ingest(
            (0..20_000u128).map(|i| member(id(i), vec![7; 200])),
            IngestOptions {
                lanes: 2,
                in_flight_bytes: Some(limit),
                ..IngestOptions::default()
            },
        )
        .unwrap();
    assert_eq!(report.claims, 20_000);
    // A batch is sent early once it holds a fair share of the budget, so
    // the peak can pass the limit by at most one claim per lane.
    assert!(
        report.peak_in_flight_bytes <= limit + 2 * 1024,
        "{report:?}"
    );
    assert!(report.peak_in_flight_bytes > 0);
}

#[test]
fn memory_budget_sizes_the_in_flight_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        OpenOptions {
            memory_budget: Some(256 << 10),
            ..OpenOptions::default()
        },
    )
    .unwrap();
    let report = db
        .ingest(
            (0..10_000u128).map(|i| member(id(i), vec![1; 200])),
            IngestOptions::default(),
        )
        .unwrap();
    assert!(
        report.peak_in_flight_bytes <= (64 << 10) + 8 * 1024,
        "{report:?}"
    );
}

#[test]
fn batch_size_follows_the_commit_time() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    // A generous target: commits are fast, so batches grow to the ceiling.
    let grown = db
        .ingest(
            (0..40_000u128).map(|i| member(id(i), vec![1])),
            IngestOptions {
                lanes: 1,
                target_commit: Duration::from_secs(10),
                max_batch_claims: 4096,
                ..IngestOptions::default()
            },
        )
        .unwrap();
    assert_eq!(grown.final_batch_claims, 4096, "{grown:?}");
    // An impossible target: every commit is too slow, so batches shrink.
    let shrunk = db
        .ingest(
            (40_000..45_000u128).map(|i| member(id(i), vec![1])),
            IngestOptions {
                lanes: 1,
                target_commit: Duration::from_nanos(1),
                ..IngestOptions::default()
            },
        )
        .unwrap();
    assert!(shrunk.final_batch_claims < 256, "{shrunk:?}");
}

#[test]
fn a_failing_lane_stops_the_ingest_and_keeps_what_committed() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        OpenOptions {
            capacity_bytes: Some(2 << 20),
            ..OpenOptions::default()
        },
    )
    .unwrap();
    let err = db
        .ingest(
            (0..1_000_000u128).map(|i| member(id(i), vec![9; 256])),
            IngestOptions {
                lanes: 2,
                max_batch_claims: 64,
                ..IngestOptions::default()
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, infinite_db::EngineError::CapacityFull { .. }),
        "{err:?}"
    );
    // Batches committed before the failure are there and whole.
    let committed: Vec<_> = (0..2_000u128).filter_map(|i| payload_of(&db, i)).collect();
    assert!(!committed.is_empty());
    assert!(committed.iter().all(|p| p == &vec![9; 256]));
}

/// Every lane can fail while the reader of the claims is blocked handing
/// over a batch on a full queue. The ingest must still return the error
/// instead of waiting for a lane that is gone.
#[test]
fn every_lane_failing_never_strands_the_producer() {
    for _ in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open_with(
            dir.path(),
            OpenOptions {
                capacity_bytes: Some(256 << 10),
                ..OpenOptions::default()
            },
        )
        .unwrap();
        let err = db
            .ingest(
                (0..1_000_000u128).map(|i| member(id(i), vec![9; 256])),
                IngestOptions {
                    lanes: 1,
                    max_batch_claims: 1,
                    ..IngestOptions::default()
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, infinite_db::EngineError::CapacityFull { .. }),
            "{err:?}"
        );
    }
}
