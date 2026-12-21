//! Closed indexes: incidence, chart, judgment, and the claim feed.

use std::time::Duration;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::index::brute_cell;
use infinite_db::judgment::{ArbiterId, JudgmentId, JudgmentRecord, JudgmentVerdict, SubjectPin};
use infinite_db::judgment_codec::encode_record;
use infinite_db::kind::{Directionality, KIND_JUDGMENT, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::sealed_cut::SealedCut;
use infinite_db::session::VersionVector;
use infinite_db::{
    Claim, Database, EngineError, FeedError, NodeId, Presence, ReadView, RevisionId, SpaceId,
};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
use infinite_db_vkey::order::Order;
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};

fn key(bits: &[bool]) -> VectorKey {
    VectorKey::new(vec![Lane::from_bools(bits, true)])
}

fn place_payload(bits: &[bool]) -> Vec<u8> {
    let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key(bits)));
    payload
}

fn place(id: u128, child: u128, bits: &[bool]) -> Claim {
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
    .with_payload(place_payload(bits))
}

fn commit(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.wait_indexes().unwrap();
}

fn admit_chart(db: &Database) {
    db.catalog()
        .admit_chart(
            NodeId::from_raw(1),
            ChartSpec {
                axes: vec![AxisSpec { max_bits: 8 }],
            },
        )
        .unwrap();
}

#[test]
fn chart_candidates_match_an_independent_scan_and_ignore_block_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(
        &db,
        vec![
            place(10, 110, &[true, false, true]),
            place(11, 111, &[true, false, false]),
            place(12, 112, &[false, true]),
        ],
    );
    let cell = key(&[true, false]);
    let from_index = db.chart_cell(NodeId::from_raw(1), &cell);
    let from_scan = brute_cell(&db.export_claims(), NodeId::from_raw(1), &cell);
    assert_eq!(from_index, from_scan);
    assert!(from_index.windows(2).all(|pair| pair[0] <= pair[1]));
    let hilbert = db.chart_block_order(NodeId::from_raw(1), Order::Hilbert);
    let pessimal = db.chart_block_order(NodeId::from_raw(1), Order::Pessimal);
    assert_ne!(hilbert, pessimal);
    assert_eq!(
        db.chart_cell(NodeId::from_raw(1), &cell),
        from_index,
        "changing block order does not change the answer"
    );
    let region = BoxQuery {
        lanes: vec![LaneSpan {
            lo_bits: 0,
            hi_bits: u64::MAX,
            len_bits: 1,
        }],
    };
    let boxed = db.chart_box(NodeId::from_raw(1), &region);
    assert!(boxed.windows(2).all(|pair| pair[0] <= pair[1]));
}

#[test]
fn appending_a_live_claim_only_grows_the_surface() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    let edge = |id, tail, head| {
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
    };
    commit(&db, vec![edge(2, 200, 201), place(10, 110, &[true])]);
    let hub = NodeId::from_raw(200);
    let before_edges: Vec<_> = db
        .incident(hub, Some(Polarity::Tail), None)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let query = VectorKey::new(vec![Lane::from_bools(&[true], false)]);
    let before_cells = db.chart_cell(NodeId::from_raw(1), &query);
    commit(&db, vec![edge(3, 200, 202), place(11, 111, &[true, false])]);
    let after_edges: Vec<_> = db
        .incident(hub, Some(Polarity::Tail), None)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let after_cells = db.chart_cell(NodeId::from_raw(1), &query);
    assert!(before_edges.iter().all(|id| after_edges.contains(id)));
    assert!(before_cells.iter().all(|id| after_cells.contains(id)));
    assert!(after_edges.len() > before_edges.len());
    assert!(after_cells.len() > before_cells.len());
}

#[test]
fn the_feed_is_complete_and_a_stalled_stream_does_not_block_a_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(&db, vec![place(10, 110, &[true]), place(11, 111, &[false])]);
    let mut stream = db.subscribe(&VersionVector::default()).unwrap();
    let mut got = stream.next_chunk(1);
    let rest = stream.next_chunk(10);
    got.extend(rest);
    let mut expected: Vec<_> = db.export_claims();
    expected.sort_by_key(|claim| (claim.session().0, claim.revision(), claim.id()));
    assert_eq!(got, expected);
    let mut parked = db.subscribe(&VersionVector::default()).unwrap();
    commit(&db, vec![place(12, 112, &[true, true])]);
    assert_eq!(parked.remaining(), expected.len());
    let mut followed = Vec::new();
    loop {
        let chunk = parked.next_chunk(8);
        if chunk.is_empty() {
            break;
        }
        followed.extend(chunk);
    }
    assert_eq!(followed.len(), expected.len() + 1);
    assert_eq!(db.export_claims().len(), 3);
}

#[test]
fn a_cursor_behind_the_floor_yields_no_claims() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(&db, vec![place(10, 110, &[true])]);
    let claim = db.export_claims().pop().unwrap();
    let mut floor = VersionVector::default();
    floor.insert(claim.session(), claim.revision());
    db.set_feed_floor(floor.clone()).unwrap();
    let mut cursor = VersionVector::default();
    cursor.insert(claim.session(), RevisionId::ZERO);
    match db.subscribe(&cursor) {
        Err(FeedError::BehindRetention { oldest_available }) => {
            assert_eq!(
                oldest_available.get(claim.session()),
                floor.get(claim.session())
            );
        }
        Ok(_) => panic!("a cursor behind retention returned claims"),
        Err(FeedError::NotCaughtUp) => panic!("derivation did not catch up"),
        Err(other) => panic!("unexpected feed error: {other:?}"),
    }
}

#[test]
fn presence_at_a_cut_distinguishes_void_tombstone_and_present() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let id = NodeId::from_raw(10);
    let early = SealedCut::at_ceiling(RevisionId::legacy(1));
    assert!(matches!(db.presence(id, &early).unwrap(), Presence::Silent));
    let session = db.open_session().unwrap();
    let written = db
        .assert_claim(
            &session,
            Claim::new(id, RevisionId::ZERO, SpaceId(1), Kind::new("member")).with_payload(vec![1]),
        )
        .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.wait_indexes().unwrap();
    assert!(matches!(
        db.presence(id, &SealedCut::at_ceiling(written)).unwrap(),
        Presence::Present(_)
    ));
    let session = db.open_session().unwrap();
    let removed = db
        .assert_claim(
            &session,
            Claim::new(id, RevisionId::ZERO, SpaceId(1), Kind::new("member")).with_tombstone(true),
        )
        .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.wait_indexes().unwrap();
    assert!(matches!(
        db.presence(id, &SealedCut::at_ceiling(written)).unwrap(),
        Presence::Present(_)
    ));
    assert!(matches!(
        db.presence(id, &SealedCut::at_ceiling(removed)).unwrap(),
        Presence::Buried { .. }
    ));
    let _ = Duration::from_millis(1);
}

#[test]
fn a_judgment_is_found_by_subject_and_by_the_subjects_place_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    let child = NodeId::from_raw(110);
    commit(&db, vec![place(10, 110, &[true, false])]);
    let placed = db.export_claims()[0].revision();
    let record = JudgmentRecord {
        id: JudgmentId(1),
        arbiter: ArbiterId(11),
        subject: SubjectPin {
            node: child,
            revision: placed,
        },
        verdict: JudgmentVerdict::Pass,
        rationale: None,
        authoring_frame: None,
    };
    commit(
        &db,
        vec![
            Claim::new(
                NodeId::from_raw(20),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new(KIND_JUDGMENT),
            )
            .with_endpoints(vec![Endpoint::new(Role::new("subject"), child)])
            .with_payload(encode_record(&record)),
        ],
    );
    assert_eq!(db.judgments_for(child), vec![NodeId::from_raw(20)]);
    let found = db.judgments_at_key(&key(&[true, false]));
    assert_eq!(found, vec![NodeId::from_raw(20)]);
}

#[test]
fn the_feed_floor_is_what_open_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(&db, vec![place(10, 110, &[true])]);
    let claim = db.export_claims().pop().unwrap();
    let mut floor = VersionVector::default();
    floor.insert(claim.session(), claim.revision());
    db.set_feed_floor(floor).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    let mut cursor = VersionVector::default();
    cursor.insert(claim.session(), RevisionId::ZERO);
    assert!(matches!(
        again.subscribe(&cursor),
        Err(FeedError::BehindRetention { .. })
    ));
}

#[test]
fn a_replaced_place_stays_at_the_old_cut_and_leaves_the_live_cell() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(&db, vec![place(10, 110, &[true, false])]);
    let before = db.read().seal(Duration::from_secs(2)).unwrap();
    commit(&db, vec![place(10, 110, &[false, true])]);
    let old_cell = key(&[true, false]);
    let new_cell = key(&[false, true]);
    assert!(db.chart_cell(NodeId::from_raw(1), &old_cell).is_empty());
    assert_eq!(
        db.chart_cell(NodeId::from_raw(1), &new_cell),
        vec![NodeId::from_raw(10)]
    );
    assert_eq!(
        db.chart_cell_sealed(NodeId::from_raw(1), &old_cell, &before)
            .unwrap(),
        vec![NodeId::from_raw(10)]
    );
    assert!(
        db.chart_cell_sealed(NodeId::from_raw(1), &new_cell, &before)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_floor_below_every_place_keeps_the_old_cut() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(&db, vec![place(10, 110, &[true, false])]);
    let before = db.read().seal(Duration::from_secs(2)).unwrap();
    commit(&db, vec![place(10, 110, &[false, true])]);
    let mut floor = VersionVector::default();
    floor.insert(
        before.vector().sessions().keys().next().copied().unwrap(),
        RevisionId::ZERO,
    );
    db.set_feed_floor(floor).unwrap();
    assert_eq!(
        db.chart_cell_sealed(NodeId::from_raw(1), &key(&[true, false]), &before)
            .unwrap(),
        vec![NodeId::from_raw(10)]
    );
}

#[test]
fn a_floor_between_place_and_replace_rejects_the_old_cut() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(&db, vec![place(10, 110, &[true, false])]);
    let first = db.export_claims().pop().unwrap();
    let before = db.read().seal(Duration::from_secs(2)).unwrap();
    commit(&db, vec![place(10, 110, &[false, true])]);
    let mut floor = VersionVector::default();
    floor.insert(first.session(), first.revision());
    db.set_feed_floor(floor).unwrap();
    let old_cell = key(&[true, false]);
    let new_cell = key(&[false, true]);
    assert!(matches!(
        db.chart_cell_sealed(NodeId::from_raw(1), &old_cell, &before),
        Err(EngineError::BehindRetention { .. })
    ));
    assert_eq!(
        db.chart_cell(NodeId::from_raw(1), &new_cell),
        vec![NodeId::from_raw(10)]
    );
    assert!(db.chart_cell(NodeId::from_raw(1), &old_cell).is_empty());
    let tip = db.read().seal(Duration::from_secs(2)).unwrap();
    assert_eq!(
        db.chart_cell_sealed(NodeId::from_raw(1), &new_cell, &tip)
            .unwrap(),
        vec![NodeId::from_raw(10)]
    );
}

#[test]
fn a_floor_at_the_only_revision_empties_live_and_rejects_older_cuts() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(&db, vec![place(10, 110, &[true])]);
    let claim = db.export_claims().pop().unwrap();
    let before = db.read().seal(Duration::from_secs(2)).unwrap();
    let mut floor = VersionVector::default();
    floor.insert(claim.session(), claim.revision());
    db.set_feed_floor(floor).unwrap();
    assert!(db.chart_cell(NodeId::from_raw(1), &key(&[true])).is_empty());
    assert!(matches!(
        db.chart_cell_sealed(NodeId::from_raw(1), &key(&[true]), &before),
        Err(EngineError::BehindRetention { .. })
    ));
}

#[test]
fn reopen_after_a_floor_does_not_restore_a_pruned_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    admit_chart(&db);
    commit(&db, vec![place(10, 110, &[true])]);
    let claim = db.export_claims().pop().unwrap();
    let mut floor = VersionVector::default();
    floor.insert(claim.session(), claim.revision());
    db.set_feed_floor(floor).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(
        again
            .chart_cell(NodeId::from_raw(1), &key(&[true]))
            .is_empty()
    );
}

// D-050-39: live reads tell buried from silent without a sealed cut.
#[test]
fn live_presence_tells_buried_from_silent() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let id = NodeId::from_raw(20);
    assert!(db.presence_in(id, ReadView::Live).is_silent());
    let session = db.open_session().unwrap();
    db.assert_claim(
        &session,
        Claim::new(id, RevisionId::ZERO, SpaceId(1), Kind::new("member")).with_payload(vec![1]),
    )
    .unwrap();
    db.commit(&session).unwrap();
    assert!(db.presence_in(id, ReadView::Live).is_present());
    db.assert_claim(
        &session,
        Claim::new(id, RevisionId::ZERO, SpaceId(1), Kind::new("member")).with_tombstone(true),
    )
    .unwrap();
    db.commit(&session).unwrap();
    let live = db.presence_in(id, ReadView::Live);
    assert!(live.is_buried(), "{live:?}");
    assert!(db.fetch_latest(id, ReadView::Live).is_none());
    assert!(db.live_view().presence(id).is_buried());
    assert!(db.live_view().presence(NodeId::from_raw(21)).is_silent());
}
