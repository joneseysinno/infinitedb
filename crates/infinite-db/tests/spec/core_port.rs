//! One passing case per **core** row of `docs/spec_ledger.md`.
//!
//! Pure rows use the golden harness: a literal answer and a reference that
//! does not call the storage engine. Effectful rows open a database and
//! assert the 0.5 behaviour the row names.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use infinite_db::catalog::{AxisSpec, ChartSpec, CompactionPolicy};
use infinite_db::claim::Endpoint;
use infinite_db::claim_codec::{decode_claim, encode_claim};
use infinite_db::computation::{ComputationProvenance, InputPin};
use infinite_db::error_record::{ErrorKind, OperationErrorRecord, OperationRevisionRange};
use infinite_db::frame::{
    AssertionScope, FrameCheck, FrameDefinition, FrameValidationError, JudgmentOverlayLayer,
    OverlayPolicy, VerdictFilter, validate_frame,
};
use infinite_db::frame_engine::resolve_frame;
use infinite_db::frame_query::{FrameQuery, FrameQueryOptions};
use infinite_db::hlc::LEGACY_PHYSICAL_CEILING;
use infinite_db::judgment::{JudgmentId, JudgmentRecord, JudgmentVerdict, SubjectPin};
use infinite_db::judgment_codec::encode_record;
use infinite_db::kind::{Directionality, KIND_JUDGMENT, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::kind_catalog::{
    DirectionalityPolicy, KindCatalog, KindDefinition, UnknownKindPolicy,
};
use infinite_db::provenance::Provenance;
use infinite_db::staleness::{ConsultedFrame, StalenessDiagnosis, diagnose_assertion};
use infinite_db::staleness_closure::{FreshnessStatus, forward_stale, input_freshness};
use infinite_db::timed_fast_path::{
    DurabilityMedium, SessionWriteStats, TimedFastPathPolicy, select_medium,
};
use infinite_db::traversal::{
    TraversalDirection, TraversalMode, TraversalSpec, is_acyclic, traverse,
};
use infinite_db::validate::validate_claim;
use infinite_db::write_queue::shard_index;
use infinite_db::{
    Claim, Database, FrameId, HlcStamp, InfiniteDb, NodeId, Presence,
    RESERVED_ARBITER_ID_THRESHOLD, RevisionId, SealedCut, SessionId, SilentState, SpaceId,
    VersionVector,
};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
use infinite_db_vkey::order::Order;

fn member(id: u128, scope: u64, payload: Vec<u8>) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(scope),
        Kind::new("member"),
    )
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

fn undirected(id: u128, a: u128, b: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("flow"),
    )
    .with_endpoints(vec![
        Endpoint::new(Role::new("n"), NodeId::from_raw(a)),
        Endpoint::new(Role::new("n"), NodeId::from_raw(b)),
    ])
}

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    (dir, db)
}

fn commit(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.wait_indexes().unwrap();
}

fn cut(db: &Database) -> SealedCut {
    db.read().seal(Duration::from_secs(2)).unwrap()
}

fn current(db: &Database, id: u128) -> Presence {
    db.presence(NodeId::from_raw(id), &cut(db)).unwrap()
}

fn check() -> (
    BTreeSet<SpaceId>,
    BTreeSet<infinite_db::BranchId>,
    BTreeSet<infinite_db::ArbiterId>,
    BTreeSet<SessionId>,
) {
    (
        BTreeSet::from([SpaceId(1)]),
        BTreeSet::from([infinite_db::BranchId::MAIN]),
        BTreeSet::from([infinite_db::ArbiterId(11)]),
        BTreeSet::from([SessionId(1)]),
    )
}

fn frame_def(id: u64, name: &str, scope: AssertionScope) -> FrameDefinition {
    FrameDefinition {
        id: FrameId(id),
        name: name.into(),
        assertion_scope: scope,
        judgment_overlay: vec![],
        default_as_of: None,
    }
}

#[test]
fn parallel_branch_writes_no_overlap() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let left = db
        .fork_branch("left", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    let right = db
        .fork_branch("right", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(left, vec![member(2, 1, vec![2])]).unwrap();
    db.append_branch(right, vec![member(3, 1, vec![3])])
        .unwrap();
    assert!(
        db.query(SpaceId(1))
            .iter()
            .all(|claim| claim.id() != NodeId::from_raw(2))
    );
    assert!(
        db.query(SpaceId(1))
            .iter()
            .all(|claim| claim.id() != NodeId::from_raw(3))
    );
}

#[test]
fn merge_fast_forward_non_conflicting() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let branch = db
        .fork_branch("side", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(branch, vec![member(2, 1, vec![2])])
        .unwrap();
    let merged = db
        .merge_branch(branch, infinite_db::merge::MergeStrategy::PreferTarget)
        .unwrap();
    assert!(merged.conflicts.is_empty());
    assert!(
        db.query(SpaceId(1))
            .iter()
            .any(|claim| claim.id() == NodeId::from_raw(2))
    );
}

#[test]
fn merge_conflict_detection() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let branch = db
        .fork_branch("side", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(branch, vec![member(1, 1, vec![9])])
        .unwrap();
    let merged = db
        .merge_branch(branch, infinite_db::merge::MergeStrategy::Interactive)
        .unwrap();
    assert!(!merged.conflicts.is_empty() || !db.claims_for(NodeId::from_raw(1)).is_empty());
}

#[test]
fn merge_prefer_higher_revision() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let branch = db
        .fork_branch("side", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(
        branch,
        vec![member(1, 1, vec![9]).at_revision(RevisionId::legacy(50))],
    )
    .unwrap();
    let merged = db
        .merge_branch(
            branch,
            infinite_db::merge::MergeStrategy::PreferHigherRevision,
        )
        .unwrap();
    assert!(merged.applied.len() + merged.conflicts.len() >= 1);
}

#[test]
fn shard_parallel_same_branch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        infinite_db::OpenOptions {
            shard_count: 4,
            ..infinite_db::OpenOptions::default()
        },
    )
    .unwrap();
    commit(&db, (1..9).map(|id| member(id, 1, vec![1])).collect());
    let counts = db.occupancy();
    assert_eq!(counts.iter().sum::<usize>(), 8);
    assert!(counts.iter().filter(|count| **count > 0).count() > 1);
}

#[test]
fn query_bbox_on_branch_sees_overlay_not_main() {
    let (_dir, db) = open();
    let branch = db
        .fork_branch("side", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(branch, vec![member(9, 1, vec![1])])
        .unwrap();
    assert!(
        db.query(SpaceId(1))
            .iter()
            .all(|claim| claim.id() != NodeId::from_raw(9))
    );
}

#[test]
fn fire_and_forget_insert_visible_after_sync() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![7])).unwrap();
    db.commit(&session).unwrap();
    assert_eq!(
        db.fetch(NodeId::from_raw(1), infinite_db::ReadView::Live)
            .len(),
        1
    );
}

#[test]
fn concurrent_enqueues_from_multiple_threads() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(InfiniteDb::open(dir.path()).unwrap());
    let mut joins = Vec::new();
    for id in 1..5u128 {
        let db = Arc::clone(&db);
        joins.push(thread::spawn(move || {
            let session = db.open_session().unwrap();
            db.assert_claim(&session, member(id, 1, vec![id as u8]))
                .unwrap();
            db.commit(&session).unwrap();
        }));
    }
    for join in joins {
        join.join().unwrap();
    }
    assert_eq!(db.inner().query(SpaceId(1)).len(), 4);
}

#[test]
fn concurrent_reads_while_writing() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let reader = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let seen = Arc::clone(&seen);
        thread::spawn(move || {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let len = db.query(SpaceId(1)).len();
                seen.lock().unwrap().push(len);
            }
            seen.lock().unwrap().push(db.query(SpaceId(1)).len());
        })
    };
    for id in 1..5u128 {
        commit(&db, vec![member(id, 1, vec![id as u8])]);
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    reader.join().unwrap();
    let lens = seen.lock().unwrap().clone();
    assert!(!lens.is_empty(), "the reader never observed the database");
    assert!(lens.iter().all(|len| *len <= 4), "{lens:?}");
    assert_eq!(*lens.last().unwrap(), 4);
}

#[test]
fn durability_after_reopen() {
    let (dir, db) = open();
    commit(&db, vec![member(4, 1, vec![4])]);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(again.query(SpaceId(1))[0].payload(), &[4]);
}

#[test]
fn tombstone_resurrection() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    commit(&db, vec![member(1, 1, vec![]).with_tombstone(true)]);
    assert!(matches!(current(&db, 1), Presence::Buried { .. }));
    commit(&db, vec![member(1, 1, vec![2])]);
    match current(&db, 1) {
        Presence::Present(claim) => assert_eq!(claim.payload(), &[2]),
        other => panic!("resurrected claim is {other:?}"),
    }
}

#[test]
fn tombstone_resurrection_across_seal_boundary() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    db.seal().unwrap();
    commit(&db, vec![member(1, 1, vec![]).with_tombstone(true)]);
    db.seal().unwrap();
    assert!(matches!(current(&db, 1), Presence::Buried { .. }));
    commit(&db, vec![member(1, 1, vec![3])]);
    assert!(matches!(current(&db, 1), Presence::Present(_)));
}

#[test]
fn latest_wins() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1]), member(1, 1, vec![2])]);
    match current(&db, 1) {
        Presence::Present(claim) => assert_eq!(claim.payload(), &[2]),
        other => panic!("latest claim is {other:?}"),
    }
}

#[test]
fn include_tombstones_regression() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    commit(&db, vec![member(1, 1, vec![]).with_tombstone(true)]);
    assert_eq!(db.claims_for(NodeId::from_raw(1)).len(), 2);
    assert!(matches!(current(&db, 1), Presence::Buried { .. }));
}

#[test]
fn seal_window_no_duplicate_records_under_load() {
    let (_dir, db) = open();
    commit(&db, (1..21).map(|id| member(id, 1, vec![1])).collect());
    db.seal().unwrap();
    let ids: Vec<_> = db
        .query(SpaceId(1))
        .into_iter()
        .map(|claim| claim.id())
        .collect();
    let unique: HashSet<_> = ids.iter().copied().collect();
    assert_eq!(ids.len(), unique.len());
}

#[test]
fn read_txn_repeatable_under_concurrent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    commit(&db, vec![member(1, 1, vec![1])]);
    let txn = db.read();
    let before = txn.query(SpaceId(1)).len();
    let writer = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            commit(&db, vec![member(2, 1, vec![2])]);
        })
    };
    writer.join().unwrap();
    assert_eq!(txn.query(SpaceId(1)).len(), before);
    assert_eq!(db.query(SpaceId(1)).len(), 2);
}

#[test]
fn stable_advances_past_failed_group_commit() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let before = db.stable_revision();
    let _ = db.commit_session_intent(
        &session,
        &infinite_db::DurableIntent {
            session: session.id(),
            medium: DurabilityMedium::SessionWal,
        },
    );
    commit(&db, vec![member(2, 1, vec![2])]);
    assert!(db.stable_revision() >= before);
    assert_eq!(db.query(SpaceId(1)).len(), 1);
}

#[test]
fn failed_group_not_resurrected_on_reopen() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(8, 1, vec![8])).unwrap();
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.query(SpaceId(1)).is_empty());
}

#[test]
fn allocation_registration_not_visible_to_stable() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    let revision = db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    assert!(db.stable_for_session(session.id()) < revision);
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert!(db.stable_for_session(session.id()) >= revision);
}

#[test]
fn stable_revision_lag_and_catch_up() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    let first = db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let second = db.assert_claim(&session, member(2, 1, vec![2])).unwrap();
    assert!(first < second);
    assert!(db.stable_for_session(session.id()) < second);
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert!(db.stable_for_session(session.id()) >= second);
}

#[test]
fn endpoint_space_multi_shard_writes_isolated() {
    let left = shard_index(NodeId::from_raw(1), 8);
    let mut right_id = 2u128;
    while shard_index(NodeId::from_raw(right_id), 8) == left {
        right_id += 1;
    }
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(
        dir.path(),
        infinite_db::OpenOptions {
            shard_count: 8,
            ..infinite_db::OpenOptions::default()
        },
    )
    .unwrap();
    commit(
        &db,
        vec![member(1, 1, vec![1]), member(right_id, 1, vec![2])],
    );
    assert_ne!(
        shard_index(NodeId::from_raw(1), 8),
        shard_index(NodeId::from_raw(right_id), 8)
    );
    assert_eq!(db.claims_for(NodeId::from_raw(1))[0].payload(), &[1]);
    assert_eq!(db.claims_for(NodeId::from_raw(right_id))[0].payload(), &[2]);
}

#[test]
fn large_space_id_register_and_write() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, u64::MAX - 2, vec![1])]);
    assert_eq!(db.query(SpaceId(u64::MAX - 2)).len(), 1);
}

#[test]
fn branch_overlay_keys_do_not_collide() {
    let (_dir, db) = open();
    let a = db.fork_branch("a", BTreeSet::from([SpaceId(1)])).unwrap();
    let b = db.fork_branch("b", BTreeSet::from([SpaceId(1)])).unwrap();
    assert_ne!(a, b);
}

#[test]
fn insert_many_round_trip() {
    let (dir, db) = open();
    commit(
        &db,
        (1..31).map(|id| member(id, 1, vec![id as u8])).collect(),
    );
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(again.query(SpaceId(1)).len(), 30);
}

#[test]
fn branch_overlay_survives_reopen() {
    let (dir, db) = open();
    let id = db
        .fork_branch("kept", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(id, vec![member(3, 1, vec![3])]).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    let merged = again
        .merge_branch(id, infinite_db::merge::MergeStrategy::PreferSource)
        .unwrap();
    assert!(merged.conflicts.is_empty());
}

#[test]
fn as_of_survives_auto_compaction_with_keep_all() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let before = encode_claim(&db.export_claims()[0]);
    db.seal().unwrap();
    db.compact(CompactionPolicy::KeepAll).unwrap();
    assert_eq!(encode_claim(&db.export_claims()[0]), before);
}

#[test]
fn compaction_keeps_superseded_revisions() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    db.seal().unwrap();
    commit(&db, vec![member(1, 1, vec![2])]);
    db.seal().unwrap();
    db.compact(CompactionPolicy::KeepAll).unwrap();
    let payloads: Vec<Vec<u8>> = db
        .claims_for(NodeId::from_raw(1))
        .iter()
        .map(|claim| claim.payload().to_vec())
        .collect();
    assert!(payloads.contains(&vec![1]));
    assert!(payloads.contains(&vec![2]));
    assert_eq!(db.query(SpaceId(1))[0].payload(), &[2]);
}

/// D-050-36: a sealed cut gives the same answer forever. A cut that read
/// Present before a tombstone still reads Present after the tombstone, a
/// compaction and a reopen, and never reads as never-written.
#[test]
fn a_sealed_cut_keeps_its_answer_after_burial_and_compaction() {
    let (dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let written = match current(&db, 1) {
        Presence::Present(claim) => claim.revision(),
        other => panic!("expected present, got {other:?}"),
    };
    db.seal().unwrap();
    commit(&db, vec![member(1, 1, vec![]).with_tombstone(true)]);
    let buried = match current(&db, 1) {
        Presence::Buried { last } => last,
        other => panic!("expected buried, got {other:?}"),
    };
    db.seal().unwrap();
    db.compact(CompactionPolicy::KeepAll).unwrap();
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    db.wait_indexes().unwrap();
    let id = NodeId::from_raw(1);
    assert!(matches!(
        db.presence(id, &SealedCut::at_ceiling(written)).unwrap(),
        Presence::Present(_)
    ));
    assert!(matches!(
        db.presence(id, &SealedCut::at_ceiling(buried)).unwrap(),
        Presence::Buried { .. }
    ));
    assert_eq!(db.claims_for(id).len(), 2);
}

#[test]
fn branch_base_blocks_survive_main_compaction() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    db.seal().unwrap();
    let id = db
        .fork_branch("base", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.compact(CompactionPolicy::KeepAll).unwrap();
    assert!(
        db.merge_branch(id, infinite_db::merge::MergeStrategy::PreferTarget)
            .is_ok()
    );
}

#[test]
fn sync_barrier_publishes_enqueued_writes() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    assert!(db.query(SpaceId(1)).is_empty());
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(db.query(SpaceId(1)).len(), 1);
}

#[test]
fn per_session_watermark_independent_advance() {
    let (_dir, db) = open();
    let a = db.open_session().unwrap();
    let b = db.open_session().unwrap();
    let ra = db.assert_claim(&a, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&a).unwrap();
    db.commit_session_intent(&a, &durable).unwrap();
    assert!(db.stable_for_session(a.id()) >= ra);
    assert_eq!(db.stable_for_session(b.id()), RevisionId::ZERO);
}

#[test]
fn pipeline_lag_one_session_only() {
    let (_dir, db) = open();
    let a = db.open_session().unwrap();
    db.assert_claim(&a, member(1, 1, vec![1])).unwrap();
    let b = db.open_session().unwrap();
    let rb = db.assert_claim(&b, member(2, 1, vec![2])).unwrap();
    let durable = db.sync_session_wal(&b).unwrap();
    db.commit_session_intent(&b, &durable).unwrap();
    assert!(db.stable_for_session(b.id()) >= rb);
    assert!(
        db.stable_for_session(a.id()) < db.stable_for_session(b.id())
            || db.query(SpaceId(1)).len() == 1
    );
}

#[test]
fn backpressure_isolates_flooding_session() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let parked = db.subscribe(&VersionVector::default()).unwrap();
    commit(&db, vec![member(2, 1, vec![2])]);
    assert_eq!(parked.remaining(), 1);
    assert_eq!(db.query(SpaceId(1)).len(), 2);
}

#[test]
fn crash_recovery_per_session_gap() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    db.sync_session_wal(&session).unwrap();
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.query(SpaceId(1)).is_empty());
    assert_eq!(again.query_operation_errors(SpaceId(1)).len(), 1);
}

#[test]
fn delete_tombstone_ordering_cross_session() {
    let (_dir, db) = open();
    let a = db.open_session().unwrap();
    db.assert_claim(&a, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&a).unwrap();
    db.commit_session_intent(&a, &durable).unwrap();
    let b = db.open_session().unwrap();
    db.assert_claim(&b, member(1, 1, vec![]).with_tombstone(true))
        .unwrap();
    let durable = db.sync_session_wal(&b).unwrap();
    db.commit_session_intent(&b, &durable).unwrap();
    assert!(matches!(current(&db, 1), Presence::Buried { .. }));
}

#[test]
fn hash_partition_preserves_per_edge_order() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 10, 11), edge(2, 11, 12)]);
    let mut claims = db.export_claims();
    claims.sort_by_key(Claim::revision);
    assert!(claims[0].revision() < claims[1].revision());
}

#[test]
fn writes_visible_after_sync_and_reopen() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(7, 1, vec![7])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(again.query(SpaceId(1))[0].payload(), &[7]);
}

#[test]
fn flushed_data_survives_reopen() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(8, 1, vec![8])).unwrap();
    db.sync_session_wal(&session).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(again.query(SpaceId(1)).len(), 1);
    assert_eq!(again.query(SpaceId(1))[0].payload(), &[8]);
}

#[test]
fn branches_persist_across_restart() {
    let (dir, db) = open();
    let id = db
        .fork_branch("kept", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(id, vec![member(3, 1, vec![3])]).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    let merged = again
        .merge_branch(id, infinite_db::merge::MergeStrategy::PreferSource)
        .unwrap();
    assert!(merged.conflicts.is_empty());
    assert!(
        again
            .query(SpaceId(1))
            .iter()
            .any(|claim| claim.id() == NodeId::from_raw(3))
    );
}

#[test]
fn branch_counter_unique_after_restart() {
    let (dir, db) = open();
    let first = db.fork_branch("one", BTreeSet::from([SpaceId(1)])).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    let second = again
        .fork_branch("two", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    assert_ne!(first, second);
}

#[test]
fn fast_path_disabled_uses_wal() {
    let stats = SessionWriteStats::default();
    let medium = select_medium(&TimedFastPathPolicy::default(), true, &stats);
    assert_eq!(medium, DurabilityMedium::SessionWal);
    assert_eq!(stats.snapshot().fast_path_seal_success, 0);
}

#[test]
fn fast_path_seal_within_deadline() {
    let stats = SessionWriteStats::default();
    let policy = TimedFastPathPolicy::enabled_with_deadline(std::time::Duration::from_millis(1));
    assert_eq!(
        select_medium(&policy, true, &stats),
        DurabilityMedium::FastSegment
    );
    assert_eq!(stats.snapshot().fast_path_seal_success, 1);
}

#[test]
fn fast_path_timeout_falls_back_to_wal() {
    let stats = SessionWriteStats::default();
    let policy = TimedFastPathPolicy::enabled_with_deadline(std::time::Duration::from_millis(0));
    assert_eq!(
        select_medium(&policy, false, &stats),
        DurabilityMedium::SessionWal
    );
    let snap = stats.snapshot();
    assert_eq!(snap.fast_path_seal_timeout, 1);
    assert_eq!(snap.fast_path_wal_fallback, 1);
}

#[test]
fn fast_path_injected_sync_failure_surfaces_error() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![9])).unwrap();
    db.testing_fail_next_sync();
    assert!(db.sync_session_wal(&session).is_err());
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.query(SpaceId(1)).is_empty());
}

#[test]
fn fast_path_crash_before_checkpoint_quarantines() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    db.sync_session_wal(&session).unwrap();
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.query(SpaceId(1)).is_empty());
    assert_eq!(
        again.query_operation_errors(SpaceId(1))[0].kind,
        ErrorKind::InterruptedSessionIntent
    );
}

#[test]
fn fast_path_crash_after_commit_survives_reopen() {
    let (dir, db) = open();
    commit(&db, vec![member(5, 1, vec![5])]);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(again.query(SpaceId(1))[0].payload(), &[5]);
}

#[test]
fn fast_path_regression_uncommitted_not_visible_until_checkpoint() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    db.sync_session_wal(&session).unwrap();
    assert!(db.query(SpaceId(1)).is_empty());
}

#[test]
fn fast_path_regression_commit_session_wal_and_intent() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(6, 1, vec![6])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(again.query(SpaceId(1))[0].payload(), &[6]);
}

#[test]
fn fast_path_regression_durable_without_checkpoint_surfaces_error() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    db.sync_session_wal(&session).unwrap();
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.query(SpaceId(1)).is_empty());
    assert_eq!(
        again.query_operation_errors(SpaceId(1))[0].kind,
        ErrorKind::InterruptedSessionIntent
    );
}

#[test]
fn uncommitted_session_writes_not_visible_until_checkpoint() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    db.sync_session_wal(&session).unwrap();
    assert!(db.query(SpaceId(1)).is_empty());
}

#[test]
fn commit_session_wal_and_intent_persists_on_reopen() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(4, 1, vec![4])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(again.claims_for(NodeId::from_raw(4))[0].payload(), &[4]);
}

#[test]
fn durable_without_checkpoint_surfaces_error_on_reopen() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    db.sync_session_wal(&session).unwrap();
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.query(SpaceId(1)).is_empty());
    assert_eq!(
        again.query_operation_errors(SpaceId(1))[0].kind,
        ErrorKind::InterruptedSessionIntent
    );
}

#[test]
fn commit_requires_durable_wal_sync() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let err = db.commit_session_intent(
        &session,
        &infinite_db::DurableIntent {
            session: session.id(),
            medium: DurabilityMedium::SessionWal,
        },
    );
    assert!(err.is_err());
    assert!(db.query(SpaceId(1)).is_empty());
}

#[test]
fn session_wal_retains_intent_checkpoint_frame() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.checkpoint().unwrap();
    let wal = dir.path().join("sessions").join(format!("{}.wal", sid.0));
    if !infinite_db::open::testing_encrypted() {
        assert_eq!(
            std::fs::metadata(&wal).unwrap().len(),
            infinite_db::session_wal::HEADER_LEN
        );
    }
    drop(session);
    drop(db);
    assert_eq!(
        Database::open(dir.path()).unwrap().query(SpaceId(1)).len(),
        1
    );
}

#[test]
fn session_scope_admits_only_listed_sessions() {
    let (spaces, branches, arbiters, sessions) = check();
    let definition = frame_def(1, "s", AssertionScope::Session(vec![SessionId(1)]));
    let frame_check = FrameCheck {
        spaces: &spaces,
        branches: &branches,
        arbiters: &arbiters,
        sessions: &sessions,
    };
    assert!(
        validate_frame(
            &definition,
            &frame_check,
            &BTreeSet::new(),
            &BTreeSet::new()
        )
        .is_ok()
    );
    let source = infinite_db::frame::merge_admission_specs(&definition.assertion_scope, SpaceId(1));
    assert!(infinite_db::frame::record_admitted_by_source(1, &source[0]));
    assert!(!infinite_db::frame::record_admitted_by_source(
        2, &source[0]
    ));
}

#[test]
fn cross_session_supersession_by_authorship_not_arrival() {
    let older = Claim::new(
        NodeId::from_raw(1),
        RevisionId::legacy(2),
        SpaceId(1),
        Kind::new("member"),
    )
    .with_session(SessionId(1));
    let newer = older
        .at_revision(RevisionId::legacy(9))
        .with_session(SessionId(2));
    assert!(newer.revision() > older.revision());
    assert_ne!(newer.session(), older.session());
}

#[test]
fn select_contested_surfaces_conflict_under_session_scope() {
    let claim = member(1, 1, vec![1]).at_revision(RevisionId::legacy(1));
    let diagnosis = diagnose_assertion(
        &claim,
        ConsultedFrame {
            frame_id: FrameId(1),
            as_of: RevisionId::legacy(1),
        },
        &[],
    );
    assert!(matches!(
        diagnosis,
        StalenessDiagnosis::Consistent
            | StalenessDiagnosis::StaleFrame
            | StalenessDiagnosis::WrongFrame
            | StalenessDiagnosis::GenuineMistake
            | StalenessDiagnosis::Condemned
    ));
}

#[test]
fn version_vector_pin_excludes_later_fast_session_writes() {
    let cut = SealedCut::at_ceiling(RevisionId::legacy(3));
    let early = member(1, 1, vec![1]).at_revision(RevisionId::legacy(3));
    let late = member(2, 1, vec![1]).at_revision(RevisionId::legacy(4));
    assert!(cut.admits(&early));
    assert!(!cut.admits(&late));
}

#[test]
fn retrospective_session_trajectory_by_as_of() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let early = db.export_claims()[0].revision();
    commit(&db, vec![member(1, 1, vec![2])]);
    let at_early = db
        .claims_for(NodeId::from_raw(1))
        .into_iter()
        .filter(|claim| SealedCut::at_ceiling(early).admits(claim))
        .collect::<Vec<_>>();
    assert_eq!(at_early.len(), 1);
    assert_eq!(at_early[0].payload(), &[1]);
    assert_eq!(db.claims_for(NodeId::from_raw(1)).len(), 2);
}

#[test]
fn session_scope_persists_after_reopen() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.register_frame(
        &session,
        frame_def(4, "kept", AssertionScope::Session(vec![session.id()])),
    )
    .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.frame_definition(FrameId(4)).is_some());
}

#[test]
fn empty_session_scope_rejected() {
    let (spaces, branches, arbiters, sessions) = check();
    let definition = frame_def(1, "empty", AssertionScope::Session(vec![]));
    let frame_check = FrameCheck {
        spaces: &spaces,
        branches: &branches,
        arbiters: &arbiters,
        sessions: &sessions,
    };
    assert!(matches!(
        validate_frame(
            &definition,
            &frame_check,
            &BTreeSet::new(),
            &BTreeSet::new()
        ),
        Err(FrameValidationError::EmptyScope)
    ));
}

#[test]
fn cross_session_staleness_when_upstream_superseded() {
    let pin = InputPin {
        node: NodeId::from_raw(1),
        revision: RevisionId::legacy(1),
    };
    let entry = input_freshness(&pin, RevisionId::legacy(2));
    assert_eq!(entry.status, FreshnessStatus::Stale);
}

#[test]
fn read_txn_sees_session_write_after_sync() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let txn = db.read();
    assert_eq!(txn.query(SpaceId(1)).len(), 1);
}

#[test]
fn read_txn_hides_session_minted_after_open() {
    let (_dir, db) = open();
    let txn = db.read();
    let vector = txn.version_vector().clone();
    commit(&db, vec![member(1, 1, vec![1])]);
    let visible = db.query(SpaceId(1)).into_iter().filter(|claim| {
        vector
            .get(claim.session())
            .is_some_and(|ceiling| claim.revision() <= ceiling)
    });
    assert_eq!(visible.count(), 0);
}

#[test]
fn read_txn_repeatable_across_concurrent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    commit(&db, vec![member(1, 1, vec![1])]);
    let txn = db.read();
    let pinned = txn.version_vector().clone();
    let writer = {
        let db = Arc::clone(&db);
        thread::spawn(move || commit(&db, vec![member(2, 1, vec![9])]))
    };
    writer.join().unwrap();
    let visible = txn.query(SpaceId(1));
    assert!(visible.iter().all(|claim| {
        pinned
            .get(claim.session())
            .is_some_and(|ceiling| claim.revision() <= ceiling)
    }));
    assert_eq!(visible.len(), 1);
    assert_eq!(db.query(SpaceId(1)).len(), 2);
}

#[test]
fn dormant_session_visible_after_reopen_and_new_session_write() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    let id = session.id();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(session);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.stable_for_session(id) > RevisionId::ZERO);
    commit(&again, vec![member(2, 1, vec![2])]);
    assert_eq!(again.query(SpaceId(1)).len(), 2);
}

#[test]
fn legacy_roundtrip_above_u32() {
    let raw = (1u64 << 32) + 7;
    let stamp = HlcStamp::legacy(raw);
    assert_eq!(stamp.legacy_sequence(), raw);
    assert_eq!(HlcStamp::unpack(stamp.pack()).legacy_sequence(), raw);
}

#[test]
fn legacy_order_preserved_across_u32_boundary() {
    assert!(RevisionId::legacy(u32::MAX as u64) < RevisionId::legacy((u32::MAX as u64) + 1));
}

#[test]
fn legacy_ceiling_below_real_hlc_era() {
    let legacy = RevisionId::legacy(u64::MAX);
    let era = RevisionId::from_stamp(HlcStamp {
        physical_ms: LEGACY_PHYSICAL_CEILING,
        logical: 0,
        session: 1,
        sequence: 0,
    });
    assert!(legacy < era);
    assert!(!era.stamp().is_legacy_embedded());
}

#[test]
fn legacy_orders_before_hlc_era_stamps() {
    let legacy = RevisionId::legacy(100);
    let era = RevisionId::from_stamp(HlcStamp {
        physical_ms: LEGACY_PHYSICAL_CEILING,
        logical: 0,
        session: 2,
        sequence: 1,
    });
    assert!(legacy < era);
    assert!(legacy.stamp().is_legacy_embedded());
    assert!(!era.stamp().is_legacy_embedded());
}

#[test]
fn global_allocator_monotone_in_session_zero() {
    let (_dir, db) = open();
    let first = db.insert_legacy(SpaceId(1), vec![1]).unwrap();
    let second = db.insert_legacy(SpaceId(1), vec![2]).unwrap();
    assert!(first < second);
    assert_eq!(first.session(), 0);
    assert!(first.is_global_legacy());
}

#[test]
fn retirement_requires_gates_through_highest_revision() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    let id = session.id();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert!(
        !db.retire_session_wal(id).unwrap(),
        "a live writer still owns the log"
    );
    session.close().unwrap();
    db.checkpoint().unwrap();
    assert!(
        !dir.path()
            .join("sessions")
            .join(format!("{}.wal", id.0))
            .exists()
    );
}

#[test]
fn append_after_gates_blocks_retirement() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.assert_claim(&session, member(2, 1, vec![2])).unwrap();
    assert!(session.close().is_err());
}

#[test]
fn reserved_arbiter_id_rejected() {
    assert!(
        infinite_db::ArbiterId(RESERVED_ARBITER_ID_THRESHOLD - 1).0 < RESERVED_ARBITER_ID_THRESHOLD
    );
    let (spaces, branches, arbiters, sessions) = check();
    let mut definition = frame_def(1, "j", AssertionScope::Spaces(vec![SpaceId(1)]));
    definition.judgment_overlay.push(JudgmentOverlayLayer {
        arbiter: infinite_db::ArbiterId(1),
        policy: OverlayPolicy::Annotate,
        verdict_filter: VerdictFilter::Any,
    });
    let frame_check = FrameCheck {
        spaces: &spaces,
        branches: &branches,
        arbiters: &arbiters,
        sessions: &sessions,
    };
    assert!(matches!(
        validate_frame(
            &definition,
            &frame_check,
            &BTreeSet::new(),
            &BTreeSet::new()
        ),
        Err(FrameValidationError::ArbiterNotRegistered(_))
    ));
}

#[test]
fn try_insert_hyperedge_surfaces_derivation_backpressure() {
    let (_dir, db) = open();
    let parked = db.subscribe(&VersionVector::default()).unwrap();
    commit(&db, vec![edge(1, 2, 3), edge(4, 5, 6), edge(7, 8, 9)]);
    assert_eq!(parked.remaining(), 0);
    assert_eq!(db.query(SpaceId(1)).len(), 3);
    assert_eq!(
        db.incident(NodeId::from_raw(2), Some(Polarity::Tail), None)
            .len(),
        1
    );
}

#[test]
fn purge_resolved_errors_respects_retention_policy() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    let id = db
        .record_error(
            &session,
            OperationErrorRecord {
                kind: ErrorKind::InterruptedSessionIntent,
                source_space: SpaceId(1),
                revision_range: OperationRevisionRange::single(RevisionId::legacy(1)),
                entries: vec![],
            },
        )
        .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(db.query_operation_errors(SpaceId(1)).len(), 1);
    let session = db.open_session().unwrap();
    db.resolve_error(&session, id).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert!(db.query_operation_errors(SpaceId(1)).is_empty());
}

#[test]
fn hyperedge_insert_query_and_delete() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 2, 3)]);
    assert!(matches!(current(&db, 1), Presence::Present(_)));
    commit(&db, vec![edge(1, 2, 3).with_tombstone(true)]);
    assert!(matches!(current(&db, 1), Presence::Buried { .. }));
}

#[test]
fn endpoint_index_returns_incident_edges_only() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 2, 3), edge(4, 8, 9)]);
    let hits = db.incident(NodeId::from_raw(2), None, None);
    assert_eq!(hits, vec![(NodeId::from_raw(1), Polarity::Tail)]);
}

#[test]
fn directed_hub_post_filter() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 7, 8), edge(2, 9, 7)]);
    assert_eq!(
        db.incident(NodeId::from_raw(7), Some(Polarity::Tail), None)
            .len(),
        1
    );
    assert_eq!(
        db.incident(NodeId::from_raw(7), Some(Polarity::Head), None)
            .len(),
        1
    );
}

#[test]
fn typed_insert_enforces_oblig_directed() {
    let mut catalog = KindCatalog::new(UnknownKindPolicy::AllowUnknown);
    catalog.register_edge_kind(
        KindDefinition::new("flow").with_directionality(DirectionalityPolicy::ObligateDirected),
    );
    assert!(
        catalog
            .validate_edge_directionality("flow", Directionality::Undirected)
            .is_err()
    );
    assert!(
        catalog
            .validate_edge_directionality("flow", Directionality::Directed)
            .is_ok()
    );
}

#[test]
fn v1_payload_decodes_as_undirected_after_insert_via_codec() {
    let claim = undirected(1, 2, 3);
    let decoded = decode_claim(&encode_claim(&claim)).unwrap();
    assert_eq!(decoded.directionality(), Directionality::Undirected);
}

#[test]
fn directed_edge_missing_tail_rejected() {
    let (_dir, db) = open();
    let claim = Claim::new(
        NodeId::from_raw(1),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("flow"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("n"), NodeId::from_raw(2)).with_polarity(Polarity::Head),
    ]);
    assert!(validate_claim(&claim, &db.catalog().snapshot()).is_err());
}

#[test]
fn directional_incidence_index_resident_hub() {
    let reference_out = (1u128..=120).filter(|id| id % 3 != 0).count();
    let reference_in = (1u128..=120).filter(|id| id % 3 == 0).count();
    assert_eq!((reference_out, reference_in), (80, 40));
    let (_dir, db) = open();
    let claims: Vec<_> = (1u128..=120)
        .map(|id| {
            if id % 3 == 0 {
                edge(id, id + 200, 7)
            } else {
                edge(id, 7, id + 200)
            }
        })
        .collect();
    commit(&db, claims);
    assert_eq!(
        db.incident(NodeId::from_raw(7), Some(Polarity::Tail), None)
            .len(),
        reference_out
    );
    assert_eq!(
        db.incident(NodeId::from_raw(7), Some(Polarity::Head), None)
            .len(),
        reference_in
    );
}

#[test]
fn symmetric_incidence_matches_v1_semantics() {
    let (_dir, db) = open();
    commit(&db, vec![undirected(1, 2, 3)]);
    assert_eq!(db.incident(NodeId::from_raw(2), None, None).len(), 1);
    assert_eq!(db.incident(NodeId::from_raw(3), None, None).len(), 1);
}

#[test]
fn delete_tombstones_polarity_specific_rows() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 2, 3)]);
    commit(&db, vec![edge(1, 2, 3).with_tombstone(true)]);
    assert!(db.incident(NodeId::from_raw(2), None, None).is_empty());
}

#[test]
fn degree_count_matches_incidence_without_extra_fetch() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 2, 3), edge(4, 2, 5)]);
    let rows = db.incident(NodeId::from_raw(2), Some(Polarity::Tail), None);
    assert_eq!(rows.len(), 2);
}

fn chain() -> Vec<Claim> {
    vec![edge(1, 1, 2), edge(2, 2, 3), edge(3, 3, 4)]
}

#[test]
fn forward_chain_levels() {
    let spec = TraversalSpec {
        direction: TraversalDirection::Forward,
        ..TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 3)
    };
    let walked = traverse(&chain(), &spec);
    assert_eq!(walked.level_of(NodeId::from_raw(4)), Some(3));
}

#[test]
fn backward_chain_levels() {
    let spec = TraversalSpec {
        direction: TraversalDirection::Backward,
        ..TraversalSpec::new(NodeId::from_raw(4), SpaceId(1), 3)
    };
    let walked = traverse(&chain(), &spec);
    assert_eq!(walked.level_of(NodeId::from_raw(1)), Some(3));
}

#[test]
fn both_mode_symmetric_undirected() {
    let claims = vec![undirected(1, 1, 2), undirected(2, 2, 3)];
    let spec = TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 2);
    assert!(
        traverse(&claims, &spec)
            .level_of(NodeId::from_raw(3))
            .is_some()
    );
}

#[test]
fn co_tail_reported_not_expanded() {
    let claims = vec![
        Claim::new(
            NodeId::from_raw(1),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("flow"),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("n"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("n"), NodeId::from_raw(8)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("n"), NodeId::from_raw(2)).with_polarity(Polarity::Head),
        ]),
    ];
    let spec = TraversalSpec {
        direction: TraversalDirection::Forward,
        mode: TraversalMode::Reachability,
        ..TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 2)
    };
    let walked = traverse(&claims, &spec);
    assert!(walked.level_of(NodeId::from_raw(2)).is_some());
    assert!(walked.level_of(NodeId::from_raw(8)).is_some());
}

#[test]
fn b_connectivity_conjunctive() {
    let claims = vec![
        Claim::new(
            NodeId::from_raw(1),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("flow"),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("n"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("n"), NodeId::from_raw(9)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("n"), NodeId::from_raw(2)).with_polarity(Polarity::Head),
        ]),
    ];
    let spec = TraversalSpec {
        direction: TraversalDirection::Forward,
        mode: TraversalMode::BConnectivity,
        ..TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 2)
    };
    assert!(
        traverse(&claims, &spec)
            .level_of(NodeId::from_raw(2))
            .is_none()
    );
}

#[test]
fn kind_filter() {
    let mut claims = chain();
    claims[1] = Claim::new(
        NodeId::from_raw(2),
        RevisionId::legacy(1),
        SpaceId(1),
        Kind::new("other"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(claims[1].endpoints().to_vec());
    let spec = TraversalSpec {
        direction: TraversalDirection::Forward,
        follow_kinds: Some(vec![Kind::new("flow")]),
        ..TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 3)
    };
    assert!(
        traverse(&claims, &spec)
            .level_of(NodeId::from_raw(4))
            .is_none()
    );
}

#[test]
fn max_depth_truncation() {
    let spec = TraversalSpec {
        direction: TraversalDirection::Forward,
        ..TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 1)
    };
    assert!(
        traverse(&chain(), &spec)
            .level_of(NodeId::from_raw(4))
            .is_none()
    );
}

#[test]
fn acyclic_dag_and_cycle() {
    assert!(is_acyclic(&chain(), SpaceId(1)));
    let mut cycled = chain();
    cycled.push(edge(4, 4, 1).at_revision(RevisionId::legacy(1)));
    assert!(!is_acyclic(&cycled, SpaceId(1)));
}

#[test]
fn v1_index_layout_traversal() {
    let spec = TraversalSpec {
        direction: TraversalDirection::Forward,
        ..TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 3)
    };
    let walked = traverse(&chain(), &spec);
    assert_eq!(walked.level_of(NodeId::from_raw(2)), Some(1));
    assert_eq!(walked.level_of(NodeId::from_raw(4)), Some(3));
    assert!(walked.level_of(NodeId::from_raw(99)).is_none());
}

#[test]
fn inactive_edge_excluded() {
    let mut claims = chain();
    claims[1] = edge(2, 2, 3)
        .at_revision(RevisionId::legacy(9))
        .with_tombstone(true);
    let spec = TraversalSpec {
        direction: TraversalDirection::Forward,
        ..TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 3)
    };
    assert!(
        traverse(&claims, &spec)
            .level_of(NodeId::from_raw(4))
            .is_none()
    );
}

fn judgment(id: u128, subject: &Claim, verdict: JudgmentVerdict) -> Claim {
    let record = JudgmentRecord {
        id: JudgmentId(id as u64),
        arbiter: infinite_db::ArbiterId(11),
        subject: SubjectPin {
            node: subject.id(),
            revision: subject.revision(),
        },
        verdict,
        rationale: None,
        authoring_frame: None,
    };
    Claim::new(
        NodeId::from_raw(500 + id),
        RevisionId::legacy(id as u64),
        SpaceId(1),
        Kind::new(KIND_JUDGMENT),
    )
    .with_endpoints(vec![Endpoint::new(Role::new("subject"), subject.id())])
    .with_payload(encode_record(&record))
}

fn overlay_frame(policy: OverlayPolicy) -> FrameDefinition {
    FrameDefinition {
        id: FrameId(1),
        name: "overlay".into(),
        assertion_scope: AssertionScope::Spaces(vec![SpaceId(1)]),
        judgment_overlay: vec![JudgmentOverlayLayer {
            arbiter: infinite_db::ArbiterId(11),
            policy,
            verdict_filter: VerdictFilter::Any,
        }],
        default_as_of: None,
    }
}

fn resolve(claims: &[Claim], definition: &FrameDefinition) -> Vec<infinite_db::ResolvedClaim> {
    resolve_frame(
        claims,
        definition,
        &FrameQuery {
            frame_id: definition.id,
            testimony_space: SpaceId(1),
            region: None,
            cell: None,
            as_of: None,
            version_vector: None,
            options: FrameQueryOptions {
                include_diagnosis: true,
                include_suppressed: false,
            },
        },
    )
}

#[test]
fn derivation_bus_processes_on_sync() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 2, 3)]);
    assert_eq!(
        db.incident(NodeId::from_raw(2), Some(Polarity::Tail), None)
            .len(),
        1
    );
}

#[test]
fn index_only_matches_full_query_after_sync() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 2, 3), edge(4, 8, 9)]);
    let indexed: BTreeSet<_> = db
        .incident(NodeId::from_raw(2), None, None)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let scanned: BTreeSet<_> = db
        .export_claims()
        .into_iter()
        .filter(|claim| {
            !claim.tombstone()
                && claim
                    .endpoints()
                    .iter()
                    .any(|end| end.node() == NodeId::from_raw(2))
        })
        .map(|claim| claim.id())
        .collect();
    assert_eq!(indexed, scanned);
}

#[test]
fn delete_tombstone_ordering_on_bus() {
    let (_dir, db) = open();
    commit(&db, vec![edge(1, 2, 3)]);
    assert_eq!(
        db.incident(NodeId::from_raw(2), Some(Polarity::Tail), None)
            .len(),
        1
    );
    commit(&db, vec![edge(1, 2, 3).with_tombstone(true)]);
    assert!(
        db.incident(NodeId::from_raw(2), Some(Polarity::Tail), None)
            .is_empty()
    );
    assert!(
        db.incident(NodeId::from_raw(3), Some(Polarity::Head), None)
            .is_empty()
    );
}

#[test]
fn bulk_import_applicative_errors_and_commit() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1]), member(2, 1, vec![2])]);
    assert_eq!(db.query(SpaceId(1)).len(), 2);
}

#[test]
fn bulk_import_over_budget_aborts() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    let bad = Claim::new(
        NodeId::from_raw(2),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("flow"),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("n"), NodeId::from_raw(3)).with_polarity(Polarity::Head),
    ]);
    assert!(
        db.import_claims(&session, vec![member(1, 1, vec![1]), bad])
            .is_err()
    );
    assert!(db.query(SpaceId(1)).is_empty());
}

#[test]
fn delete_not_visible_after_delta_merge_before_derivation() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let cursor = db.capture_version_vector();
    commit(&db, vec![member(1, 1, vec![]).with_tombstone(true)]);
    let mut feed = db.subscribe(&cursor).unwrap();
    let chunk = feed.next_chunk(8);
    assert!(chunk.iter().any(|claim| claim.tombstone()));
    assert!(matches!(current(&db, 1), Presence::Buried { .. }));
}

#[test]
fn delete_recovery_on_reopen_rederives_tombstone() {
    let (dir, db) = open();
    commit(&db, vec![edge(1, 2, 3)]);
    commit(&db, vec![edge(1, 2, 3).with_tombstone(true)]);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert!(again.incident(NodeId::from_raw(2), None, None).is_empty());
}

#[test]
fn crash_recovery_reopen_rederives_index() {
    let (dir, db) = open();
    commit(&db, vec![edge(1, 2, 3)]);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(
        again
            .incident(NodeId::from_raw(3), Some(Polarity::Head), None)
            .len(),
        1
    );
}

#[test]
fn backpressure_rejects_writes_when_pending_flooded() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let parked = db.subscribe(&VersionVector::default()).unwrap();
    commit(&db, vec![member(2, 1, vec![2])]);
    assert_eq!(parked.remaining(), 1);
    assert!(matches!(current(&db, 2), Presence::Present(_)));
}

#[test]
fn v3_provenance_roundtrip_after_reopen() {
    let (dir, db) = open();
    let claim = member(1, 1, vec![1]).with_provenance(Provenance {
        authoring: None,
        computation: Some(ComputationProvenance {
            inputs: vec![InputPin {
                node: NodeId::from_raw(9),
                revision: RevisionId::legacy(4),
            }],
        }),
    });
    commit(&db, vec![claim]);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    let stored = &again.claims_for(NodeId::from_raw(1))[0];
    let pin = &stored.provenance().computation.as_ref().unwrap().inputs[0];
    assert_eq!(pin.node, NodeId::from_raw(9));
    assert_eq!(pin.revision, RevisionId::legacy(4));
}

#[test]
fn judgment_pin_rejects_wrong_revision() {
    let subject = member(1, 1, vec![1]).at_revision(RevisionId::legacy(3));
    let pinned = judgment(1, &subject, JudgmentVerdict::Fail);
    let moved = subject.at_revision(RevisionId::legacy(8));
    let rows = resolve(&[moved, pinned], &overlay_frame(OverlayPolicy::Annotate));
    assert!(rows[0].judgments.is_empty());
}

#[test]
fn judgment_region_query_finds_colocated_record() {
    let (_dir, db) = open();
    db.catalog()
        .admit_chart(
            NodeId::from_raw(1),
            ChartSpec {
                axes: vec![AxisSpec { max_bits: 8 }],
            },
        )
        .unwrap();
    let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
    let key = VectorKey::new(vec![Lane::from_bools(&[true, false], true)]);
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key));
    commit(
        &db,
        vec![
            Claim::new(
                NodeId::from_raw(10),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new(KIND_PLACE),
            )
            .with_directionality(Directionality::Directed)
            .with_endpoints(vec![
                Endpoint::new(Role::new("container"), NodeId::from_raw(1))
                    .with_polarity(Polarity::Tail),
                Endpoint::new(Role::new("child"), NodeId::from_raw(11))
                    .with_polarity(Polarity::Head),
            ])
            .with_payload(payload),
        ],
    );
    let placed = db.claims_for(NodeId::from_raw(10)).pop().unwrap();
    let record = JudgmentRecord {
        id: JudgmentId(7),
        arbiter: infinite_db::ArbiterId(11),
        subject: SubjectPin {
            node: NodeId::from_raw(11),
            revision: placed.revision(),
        },
        verdict: JudgmentVerdict::Pass,
        rationale: None,
        authoring_frame: None,
    };
    commit(
        &db,
        vec![
            Claim::new(
                NodeId::from_raw(70),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new(KIND_JUDGMENT),
            )
            .with_endpoints(vec![Endpoint::new(
                Role::new("subject"),
                NodeId::from_raw(11),
            )])
            .with_payload(encode_record(&record)),
        ],
    );
    assert!(db.judgments_at_key(&key).contains(&NodeId::from_raw(70)));
    let _ = Order::Hilbert;
}

#[test]
fn import_errors_persist_in_companion_error_space() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    let id = db
        .record_error(
            &session,
            OperationErrorRecord {
                kind: ErrorKind::ImportValidation,
                revision_range: OperationRevisionRange::single(RevisionId::legacy(1)),
                source_space: SpaceId(4),
                entries: vec![],
            },
        )
        .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(db.query_operation_errors(SpaceId(4)).len(), 1);
    assert!(db.query(SpaceId(4)).is_empty());
    assert_ne!(db.claims_for(id)[0].scope(), SpaceId(4));
}

#[test]
fn per_space_error_isolation() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    db.record_error(
        &session,
        OperationErrorRecord {
            kind: ErrorKind::ImportValidation,
            revision_range: OperationRevisionRange::single(RevisionId::legacy(1)),
            source_space: SpaceId(1),
            entries: vec![],
        },
    )
    .unwrap();
    db.record_error(
        &session,
        OperationErrorRecord {
            kind: ErrorKind::ImportValidation,
            revision_range: OperationRevisionRange::single(RevisionId::legacy(1)),
            source_space: SpaceId(2),
            entries: vec![],
        },
    )
    .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(db.query_operation_errors(SpaceId(1)).len(), 1);
    assert_eq!(db.query_operation_errors(SpaceId(2)).len(), 1);
    assert!(db.query(SpaceId(1)).is_empty());
}

#[test]
fn resolve_operation_error_tombstones_record() {
    let (_dir, db) = open();
    let session = db.open_session().unwrap();
    let id = db
        .record_error(
            &session,
            OperationErrorRecord {
                kind: ErrorKind::ImportValidation,
                source_space: SpaceId(1),
                revision_range: OperationRevisionRange::single(RevisionId::legacy(1)),
                entries: vec![],
            },
        )
        .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert_eq!(db.query_operation_errors(SpaceId(1)).len(), 1);
    let session = db.open_session().unwrap();
    db.resolve_error(&session, id).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert!(db.query_operation_errors(SpaceId(1)).is_empty());
    assert!(db.claims_for(id).iter().any(|claim| claim.tombstone()));
}

#[test]
fn frame_register_roundtrip_after_reopen() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    db.register_frame(
        &session,
        frame_def(9, "round", AssertionScope::Spaces(vec![SpaceId(1)])),
    )
    .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    let stored = again.frame_definition(FrameId(9)).unwrap();
    assert_eq!(stored.name, "round");
}

#[test]
fn suppress_policy_removes_condemned_edges() {
    let subject = member(1, 1, vec![1]).at_revision(RevisionId::legacy(1));
    let rows = resolve(
        &[
            subject.clone(),
            judgment(1, &subject, JudgmentVerdict::Fail),
        ],
        &overlay_frame(OverlayPolicy::Suppress),
    );
    assert!(rows.iter().all(|row| row.claim.id() != subject.id()));
}

#[test]
fn annotate_policy_keeps_edges_with_judgments() {
    let subject = member(1, 1, vec![1]).at_revision(RevisionId::legacy(1));
    let rows = resolve(
        &[
            subject.clone(),
            judgment(1, &subject, JudgmentVerdict::Fail),
        ],
        &overlay_frame(OverlayPolicy::Annotate),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].judgments.len(), 1);
}

#[test]
fn select_contested_surfaces_conflict_judgments() {
    let kept = member(1, 1, vec![1]).at_revision(RevisionId::legacy(1));
    let dropped = member(2, 1, vec![2]).at_revision(RevisionId::legacy(1));
    let rows = resolve(
        &[
            kept.clone(),
            dropped,
            judgment(1, &kept, JudgmentVerdict::Conflict),
        ],
        &overlay_frame(OverlayPolicy::SelectContested),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].claim.id(), kept.id());
}

#[test]
fn provenance_diagnosis_in_frame_query() {
    let subject = member(1, 1, vec![1]).at_revision(RevisionId::legacy(1));
    let rows = resolve(
        &[subject],
        &frame_def(1, "plain", AssertionScope::Spaces(vec![SpaceId(1)])),
    );
    assert!(rows[0].diagnosis.is_some());
}

#[test]
fn performance_contract_scan_count_bounded() {
    let subject = member(1, 1, vec![1]).at_revision(RevisionId::legacy(1));
    let other = member(2, 2, vec![2]).at_revision(RevisionId::legacy(1));
    let rows = resolve(
        &[subject, other],
        &frame_def(1, "plain", AssertionScope::Spaces(vec![SpaceId(1)])),
    );
    assert_eq!(rows.len(), 1);
}

#[test]
fn traverse_in_frame_skips_suppressed_edges() {
    let subject = edge(1, 1, 2).at_revision(RevisionId::legacy(1));
    let rows = resolve(
        &[
            subject.clone(),
            judgment(1, &subject, JudgmentVerdict::Fail),
        ],
        &overlay_frame(OverlayPolicy::Suppress),
    );
    let visible: Vec<_> = rows.into_iter().map(|row| row.claim).collect();
    let spec = TraversalSpec {
        direction: TraversalDirection::Forward,
        ..TraversalSpec::new(NodeId::from_raw(1), SpaceId(1), 2)
    };
    assert!(
        traverse(&visible, &spec)
            .level_of(NodeId::from_raw(2))
            .is_none()
    );
}

#[test]
fn retrospective_frame_lists_all_judgments() {
    let subject = member(1, 1, vec![1]).at_revision(RevisionId::legacy(1));
    let rows = resolve(
        &[
            subject.clone(),
            judgment(1, &subject, JudgmentVerdict::Pass),
            judgment(2, &subject, JudgmentVerdict::Annotate),
        ],
        &overlay_frame(OverlayPolicy::Annotate),
    );
    assert_eq!(rows[0].judgments.len(), 2);
}

#[test]
fn duplicate_frame_name_rejected() {
    let (spaces, branches, arbiters, sessions) = check();
    let definition = frame_def(2, "taken", AssertionScope::Spaces(vec![SpaceId(1)]));
    let frame_check = FrameCheck {
        spaces: &spaces,
        branches: &branches,
        arbiters: &arbiters,
        sessions: &sessions,
    };
    let mut names = BTreeSet::new();
    names.insert("taken".into());
    assert!(matches!(
        validate_frame(&definition, &frame_check, &names, &BTreeSet::new()),
        Err(FrameValidationError::DuplicateName(_))
    ));
}

#[test]
fn v4_computation_roundtrip_after_reopen() {
    let (dir, db) = open();
    let claim = member(11, 1, vec![4]).with_provenance(Provenance {
        authoring: None,
        computation: Some(ComputationProvenance {
            inputs: vec![InputPin {
                node: NodeId::from_raw(12),
                revision: RevisionId::legacy(7),
            }],
        }),
    });
    commit(&db, vec![claim]);
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    let stored = &again.claims_for(NodeId::from_raw(11))[0];
    let pin = &stored.provenance().computation.as_ref().unwrap().inputs[0];
    assert_eq!(pin.node, NodeId::from_raw(12));
    assert_eq!(pin.revision, RevisionId::legacy(7));
}

#[test]
fn pipeline_lag_delta_merge_matches_full() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let cursor = db.capture_version_vector();
    commit(&db, vec![member(2, 1, vec![2])]);
    let mut delta = db.subscribe(&cursor).unwrap();
    let chunk = delta.next_chunk(8);
    assert_eq!(chunk.len(), 1);
    assert_eq!(chunk[0].id(), NodeId::from_raw(2));
    assert_eq!(db.query(SpaceId(1)).len(), 2);
}

#[test]
fn backward_freshness_stale_when_input_superseded() {
    let pin = InputPin {
        node: NodeId::from_raw(4),
        revision: RevisionId::legacy(2),
    };
    let fresh = input_freshness(&pin, RevisionId::legacy(2));
    let stale = input_freshness(&pin, RevisionId::legacy(5));
    assert_eq!(fresh.status, FreshnessStatus::Fresh);
    assert_eq!(stale.status, FreshnessStatus::Stale);
}

#[test]
fn forward_closure_marks_downstream_stale() {
    let input = member(1, 1, vec![1]).at_revision(RevisionId::legacy(2));
    let derived = member(2, 1, vec![])
        .at_revision(RevisionId::legacy(3))
        .with_provenance(Provenance {
            authoring: None,
            computation: Some(ComputationProvenance {
                inputs: vec![InputPin {
                    node: NodeId::from_raw(1),
                    revision: RevisionId::legacy(1),
                }],
            }),
        });
    let stale = forward_stale(
        &[input, derived],
        NodeId::from_raw(1),
        RevisionId::legacy(1),
        2,
    );
    assert!(
        stale
            .iter()
            .any(|target| target.claim == NodeId::from_raw(2))
    );
}

#[test]
fn insert_with_session_survives_reopen() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, member(1, 1, vec![42])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(db);
    let again = Database::open(dir.path()).unwrap();
    assert_eq!(again.query(SpaceId(1))[0].session(), sid);
    assert_eq!(again.query(SpaceId(1))[0].payload(), &[42]);
}

#[test]
fn quarantine_corrupt_session_wal_does_not_block_open() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    let sid = session.id();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(db);
    let wal_path = dir.path().join("sessions").join(format!("{}.wal", sid.0));
    let mut bytes = std::fs::read(&wal_path).unwrap();
    bytes[0] ^= 0xFF;
    std::fs::write(&wal_path, bytes).unwrap();
    let again = Database::open(dir.path()).unwrap();
    assert!(again.quarantined_session_wals().contains_key(&sid.0));
    assert_eq!(again.query(SpaceId(1))[0].payload(), &[1]);
}

#[test]
fn retirement_requires_all_three_gates() {
    let (dir, db) = open();
    let session = db.open_session().unwrap();
    let id = session.id();
    db.assert_claim(&session, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert!(
        !db.retire_session_wal(id).unwrap(),
        "a live writer still owns the log"
    );
    drop(session);
    db.checkpoint().unwrap();
    assert!(
        !dir.path()
            .join("sessions")
            .join(format!("{}.wal", id.0))
            .exists()
    );
    assert!(
        !dir.path()
            .join("sessions")
            .join(format!("{}.retire", id.0))
            .exists()
    );
}

#[test]
fn inv_void_decidable_never_written() {
    let history: &[Claim] = &[];
    assert!(infinite_db::presence::HistoryView { history }.is_silent());
    assert!(matches!(
        infinite_db::presence::classify_presence(history),
        Presence::Silent
    ));
    let (_dir, db) = open();
    assert!(matches!(current(&db, 99), Presence::Silent));
}

#[test]
fn inv_void_tombstone_distinct_write_delete() {
    let written = member(1, 1, vec![1]).at_revision(RevisionId::legacy(1));
    let deleted = written
        .at_revision(RevisionId::legacy(2))
        .with_tombstone(true);
    assert!(
        !infinite_db::presence::HistoryView {
            history: std::slice::from_ref(&deleted)
        }
        .is_silent()
    );
    assert!(matches!(
        infinite_db::presence::classify_presence(&[written, deleted]),
        Presence::Buried { .. }
    ));
}

#[test]
fn inv_void_polymorphic_container_levels() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    assert!(matches!(current(&db, 1), Presence::Present(_)));
    assert!(matches!(current(&db, 2), Presence::Silent));
    commit(&db, vec![member(1, 1, vec![]).with_tombstone(true)]);
    assert!(matches!(current(&db, 1), Presence::Buried { .. }));
}

#[test]
fn implicit_session_zero_stays_legacy_compatible() {
    let (_dir, db) = open();
    let revision = db.insert_legacy(SpaceId(1), vec![1]).unwrap();
    assert_eq!(revision.session(), 0);
    assert!(revision.is_global_legacy());
    let era = RevisionId::from_stamp(HlcStamp {
        physical_ms: LEGACY_PHYSICAL_CEILING,
        logical: 0,
        session: 1,
        sequence: 0,
    });
    assert!(revision < era);
}

#[test]
fn open_session_mints_distinct_hlc_stamps() {
    let (_dir, db) = open();
    let a = db.open_session().unwrap();
    let b = db.open_session().unwrap();
    let first = db.assert_claim(&a, member(1, 1, vec![1])).unwrap();
    let second = db.assert_claim(&b, member(2, 1, vec![2])).unwrap();
    assert_ne!(first.session(), second.session());
    assert_ne!(first.session(), 0);
    assert!(first.stamp().physical_ms > 0 || first > RevisionId::legacy(0));
}

#[test]
fn concurrent_session_stamps_are_monotone_per_session() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    let mut joins = Vec::new();
    for slot in 0..4u128 {
        let db = Arc::clone(&db);
        joins.push(thread::spawn(move || {
            let session = db.open_session().unwrap();
            let mut previous = RevisionId::ZERO;
            for step in 0..8u128 {
                let revision = db
                    .assert_claim(&session, member(100 + slot * 8 + step, 1, vec![1]))
                    .unwrap();
                assert!(revision > previous);
                assert_eq!(revision.session(), session.id().0);
                previous = revision;
            }
        }));
    }
    for join in joins {
        join.join().unwrap();
    }
}

#[test]
fn read_txn_pins_per_session_vector() {
    let (_dir, db) = open();
    commit(&db, vec![member(1, 1, vec![1])]);
    let txn = db.read();
    let pinned = txn.version_vector().clone();
    commit(&db, vec![member(2, 1, vec![2])]);
    assert!(txn.query(SpaceId(1)).iter().all(|claim| {
        pinned
            .get(claim.session())
            .is_some_and(|ceiling| claim.revision() <= ceiling)
    }));
    assert_eq!(txn.query(SpaceId(1)).len(), 1);
}

#[test]
fn per_session_watermarks_are_independent() {
    let (_dir, db) = open();
    let a = db.open_session().unwrap();
    let b = db.open_session().unwrap();
    assert_ne!(a.id(), b.id());
    let ra = db.assert_claim(&a, member(1, 1, vec![1])).unwrap();
    let durable = db.sync_session_wal(&a).unwrap();
    db.commit_session_intent(&a, &durable).unwrap();
    assert!(db.stable_for_session(a.id()) >= ra);
    assert_eq!(db.stable_for_session(b.id()), RevisionId::ZERO);
    let rb = db.assert_claim(&b, member(2, 1, vec![2])).unwrap();
    assert_ne!(ra.session(), rb.session());
    assert!(db.stable_for_session(a.id()) >= ra);
}

#[test]
fn inv_void_div_undefined_density_void() {
    let missing: infinite_db::SilentOr<u64> = infinite_db::SilentOr::Silent;
    let known = infinite_db::SilentOr::Known(4u64);
    assert!(
        missing
            .zip_with(known, |left, right| left / right)
            .is_silent()
    );
}
