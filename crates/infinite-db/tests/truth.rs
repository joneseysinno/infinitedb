//! Truth layer: judgments outlive a re-place, branches merge by facet,
//! and a sealed cut repeats.

use std::collections::BTreeSet;
use std::time::Duration;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::frame::{AssertionScope, FrameDefinition};
use infinite_db::judgment::{ArbiterId, JudgmentId, JudgmentRecord, JudgmentVerdict, SubjectPin};
use infinite_db::judgment_codec::{decode_record, encode_record};
use infinite_db::kind::{Directionality, KIND_JUDGMENT, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::merge::MergeStrategy;
use infinite_db::provenance::FrameId;
use infinite_db::sealed_cut::seal_vector;
use infinite_db::session::VersionVector;
use infinite_db::validate::encode_place_lanes;
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};

fn commit(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
}

fn ends(child: u128) -> Vec<Endpoint> {
    vec![
        Endpoint::new(Role::new("container"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), NodeId::from_raw(child)).with_polarity(Polarity::Head),
    ]
}

fn place(id: NodeId, revision: RevisionId, key: &[u8], child: u128) -> Claim {
    Claim::new(id, revision, SpaceId(1), Kind::new(KIND_PLACE))
        .with_directionality(Directionality::Directed)
        .with_endpoints(ends(child))
        .with_payload(key.to_vec())
}

#[test]
fn a_judgment_survives_its_subject_being_re_placed() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let subject_id = NodeId::from_raw(8);
    let first = db
        .assert_claim(
            &session,
            Claim::new(
                subject_id,
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("member"),
            )
            .with_payload(vec![1]),
        )
        .unwrap();
    let record = JudgmentRecord {
        id: JudgmentId(1),
        arbiter: ArbiterId(11),
        subject: SubjectPin {
            node: subject_id,
            revision: first,
        },
        verdict: JudgmentVerdict::Pass,
        rationale: None,
        authoring_frame: None,
    };
    let judgment_id = NodeId::from_raw(80);
    db.assert_claim(
        &session,
        Claim::new(
            judgment_id,
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new(KIND_JUDGMENT),
        )
        .with_endpoints(vec![Endpoint::new(Role::new("subject"), subject_id)])
        .with_payload(encode_record(&record)),
    )
    .unwrap();
    db.assert_claim(
        &session,
        Claim::new(
            subject_id,
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("member"),
        )
        .with_payload(vec![2]),
    )
    .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();

    assert_eq!(db.claims_for(subject_id).len(), 2);
    let judgment = db.claims_for(judgment_id);
    assert_eq!(judgment.len(), 1);
    let decoded = decode_record(judgment[0].payload(), subject_id).unwrap();
    assert_eq!(decoded.subject.revision, first);
    assert_ne!(
        decoded.subject.revision,
        db.claims_for(subject_id)[1].revision()
    );
}

fn key(mark: u8) -> Vec<u8> {
    let mut bytes = encode_place_lanes(Some(1));
    bytes.push(mark);
    bytes
}

#[test]
fn a_move_and_an_edit_merge_through_a_branch() {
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
    let id = NodeId::from_raw(7);
    let session = db.open_session().unwrap();
    db.import_claims(&session, vec![place(id, RevisionId::ZERO, &key(1), 2)])
        .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    let base = db.claims_for(id).pop().unwrap();
    let branch = db
        .fork_branch("move", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(branch, vec![base.clone().with_payload(key(2))])
        .unwrap();
    let editor = db.open_session().unwrap();
    db.import_claims(&editor, vec![base.with_endpoints(ends(4))])
        .unwrap();
    let durable = db.sync_session_wal(&editor).unwrap();
    db.commit_session_intent(&editor, &durable).unwrap();
    let merged = db.merge_branch(branch, MergeStrategy::Interactive).unwrap();
    assert!(merged.conflicts.is_empty(), "{:?}", merged.conflicts.len());
    let stored = merged
        .applied
        .iter()
        .find(|claim| claim.payload() == key(2))
        .expect("merged claim keeps the moved key");
    assert_eq!(stored.endpoints()[1].node(), NodeId::from_raw(4));
}

#[test]
fn a_sealed_cut_matches_each_scope_and_repeats() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    commit(
        &db,
        vec![
            Claim::new(
                NodeId::from_raw(1),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("member"),
            ),
            Claim::new(
                NodeId::from_raw(2),
                RevisionId::ZERO,
                SpaceId(2),
                Kind::new("member"),
            ),
            Claim::new(
                NodeId::from_raw(9),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("member"),
            ),
        ],
    );
    let txn = db.read();
    let cut = txn.seal(Duration::from_secs(1)).unwrap();
    let all = db.query_cut(&cut);
    let mut per_scope = db.query_cut_scope(&cut, SpaceId(1));
    per_scope.extend(db.query_cut_scope(&cut, SpaceId(2)));
    per_scope.sort_by_key(|claim| (claim.id(), claim.revision()));
    let mut all_sorted = all.clone();
    all_sorted.sort_by_key(|claim| (claim.id(), claim.revision()));
    assert_eq!(per_scope.len(), all_sorted.len());
    assert_eq!(db.query_cut(&cut).len(), all.len());
    commit(
        &db,
        vec![Claim::new(
            NodeId::from_raw(3),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("member"),
        )],
    );
    assert_eq!(db.query_cut(&cut).len(), all.len());
    assert_eq!(db.query(SpaceId(1)).len(), 3);
}

#[test]
fn seal_reports_a_session_that_has_not_committed() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let revision = db
        .assert_claim(
            &session,
            Claim::new(
                NodeId::from_raw(1),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("member"),
            ),
        )
        .unwrap();
    let mut wanted = VersionVector::default();
    wanted.0.insert(session.id(), revision);
    let err = seal_vector(&db, &wanted, Duration::from_millis(15)).unwrap_err();
    match err {
        infinite_db::EngineError::CutNotSealed { lagging } => {
            assert_eq!(lagging, vec![session.id()]);
        }
        other => panic!("unexpected {other}"),
    }
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    assert!(seal_vector(&db, &wanted, Duration::from_secs(1)).is_ok());
}

#[test]
fn a_dormant_session_is_visible_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    commit(
        &db,
        vec![Claim::new(
            NodeId::from_raw(1),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("member"),
        )],
    );
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    commit(
        &db,
        vec![Claim::new(
            NodeId::from_raw(2),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("member"),
        )],
    );
    assert_eq!(db.read().query(SpaceId(1)).len(), 2);
}

#[test]
fn a_session_frame_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    db.import_claims(
        &session,
        vec![Claim::new(
            NodeId::from_raw(1),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("member"),
        )],
    )
    .unwrap();
    db.register_frame(
        &session,
        FrameDefinition {
            id: FrameId(4),
            name: "s1-only".into(),
            assertion_scope: AssertionScope::Session(vec![session.id()]),
            judgment_overlay: vec![],
            default_as_of: None,
        },
    )
    .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    let definition = db.frame_definition(FrameId(4)).unwrap();
    assert_eq!(definition.name, "s1-only");
    let cut = db.read().seal(Duration::from_secs(1)).unwrap();
    let resolved = db.query_frame(FrameId(4), SpaceId(1), &cut).unwrap();
    assert_eq!(resolved.len(), 1);
}

fn plain(id: u128, payload: u8) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        infinite_db::Kind::new("member"),
    )
    .with_payload(vec![payload])
}

// M7: a merge used to stamp `current + 1` in the target writer's session,
// a stamp that writer never allocated. Sealed cuts and feed cursors built
// from watermarks could miss it, and the writer could mint it again.
#[test]
fn a_branch_merge_commits_through_its_own_session() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let writer = db.open_session().unwrap();
    db.assert_claim(&writer, plain(7, 1)).unwrap();
    db.commit(&writer).unwrap();
    let branch = db
        .fork_branch("edit", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    db.append_branch(branch, vec![plain(7, 2)]).unwrap();
    db.assert_claim(&writer, plain(7, 3)).unwrap();
    db.commit(&writer).unwrap();
    let target = db.claims_for(NodeId::from_raw(7)).pop().unwrap();
    let before = db.capture_version_vector();

    let merged = db
        .merge_branch(branch, MergeStrategy::PreferSource)
        .unwrap();
    let applied = merged
        .applied
        .first()
        .expect("the branch edit applies")
        .clone();
    assert_eq!(applied.payload(), &[2u8][..]);
    assert_ne!(
        applied.session(),
        writer.id(),
        "not stamped in the writer's session"
    );
    assert!(
        applied.revision() > target.revision(),
        "the merge is the latest"
    );

    // Watermarks know the stamp: a cut sealed now admits it, and a feed
    // cursor from before the merge delivers it.
    let cut = db.read().seal(Duration::from_secs(5)).unwrap();
    assert!(cut.admits(&applied));
    let mut feed = db.subscribe(&before).unwrap();
    let chunk = feed.next_chunk(usize::MAX);
    assert!(
        chunk
            .iter()
            .any(|claim| claim.residence_key() == applied.residence_key())
    );

    // The writer's next stamp is its own and does not collide.
    db.assert_claim(&writer, plain(7, 4)).unwrap();
    db.commit(&writer).unwrap();
    let history = db.claims_for(NodeId::from_raw(7));
    let mut revisions: Vec<_> = history.iter().map(Claim::revision).collect();
    revisions.dedup();
    assert_eq!(revisions.len(), 4);
}
