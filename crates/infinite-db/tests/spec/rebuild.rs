//! Fixture rebuild. Answers at a sealed cut come back from claims alone.

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::judgment::{ArbiterId, JudgmentId, JudgmentRecord, JudgmentVerdict, SubjectPin};
use infinite_db::judgment_codec::encode_record;
use infinite_db::kind::{Directionality, KIND_JUDGMENT, KIND_PLACE, Kind, Polarity, Role};
use infinite_db::sealed_cut::SealedCut;
use infinite_db::tags::{TagId, TagSet};
use infinite_db::validate::encode_place_lanes;
use infinite_db::{Claim, Database, NodeId, RevisionId, SpaceId};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;

fn key(bits: &[bool]) -> VectorKey {
    VectorKey::new(vec![Lane::from_bools(bits, true)])
}

fn place(id: u128, revision: u64, bits: &[bool]) -> Claim {
    let mut payload = encode_place_lanes(Some(1));
    payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key(bits)));
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::legacy(revision),
        SpaceId(1),
        Kind::new(KIND_PLACE),
    )
    .with_directionality(Directionality::Directed)
    .with_endpoints(vec![
        Endpoint::new(Role::new("container"), NodeId::from_raw(1)).with_polarity(Polarity::Tail),
        Endpoint::new(Role::new("child"), NodeId::from_raw(id + 100)).with_polarity(Polarity::Head),
    ])
    .with_payload(payload)
}

fn judgment(id: u128, subject: NodeId, revision: u64) -> Claim {
    let record = JudgmentRecord {
        id: JudgmentId(id as u64),
        arbiter: ArbiterId(11),
        subject: SubjectPin {
            node: subject,
            revision: RevisionId::legacy(revision),
        },
        verdict: JudgmentVerdict::Pass,
        rationale: None,
        authoring_frame: None,
    };
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::legacy(revision),
        SpaceId(1),
        Kind::new(KIND_JUDGMENT),
    )
    .with_endpoints(vec![Endpoint::new(Role::new("subject"), subject)])
    .with_payload(encode_record(&record))
}

fn answers(db: &Database, cut: &SealedCut) -> Vec<u8> {
    let claims: Vec<Claim> = db
        .export_claims()
        .into_iter()
        .filter(|claim| cut.admits(claim))
        .collect();
    let mut out = Vec::new();
    let mut nodes: Vec<NodeId> = claims
        .iter()
        .flat_map(|claim| claim.endpoints().iter().map(|endpoint| endpoint.node()))
        .collect();
    nodes.sort();
    nodes.dedup();
    for node in nodes {
        for (id, polarity) in db.incident(node, None, None) {
            out.extend_from_slice(&node.raw().to_le_bytes());
            out.extend_from_slice(&id.raw().to_le_bytes());
            out.push(match polarity {
                Polarity::Tail => 1,
                Polarity::Head => 2,
                Polarity::Neutral => 0,
            });
        }
    }
    let cell = key(&[true]);
    for id in db.chart_cell(NodeId::from_raw(1), &cell) {
        out.extend_from_slice(&id.raw().to_le_bytes());
    }
    for subject in db.judgment_subjects() {
        out.extend_from_slice(&subject.raw().to_le_bytes());
        for id in db.judgments_for(subject) {
            out.extend_from_slice(&id.raw().to_le_bytes());
        }
    }
    let mut feed: Vec<_> = claims.iter().map(Claim::id).collect();
    feed.sort();
    for id in feed {
        out.extend_from_slice(&id.raw().to_le_bytes());
    }
    out
}

fn index_files(dir: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    let index = dir.join("indexes");
    // Open reads the feed floor and rebuilds every other index from claims.
    vec![(
        "layout.bin".to_string(),
        std::fs::read(index.join("layout.bin")).unwrap_or_default(),
    )]
}

#[test]
fn rebuild_matches_claims_at_a_sealed_cut() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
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
    let session = db.open_session().unwrap();
    db.import_claims(
        &session,
        vec![
            place(10, 1, &[true, false]),
            place(11, 2, &[true, true]),
            judgment(20, NodeId::from_raw(110), 3),
        ],
    )
    .unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.wait_indexes().unwrap();
    let high = db
        .export_claims()
        .iter()
        .map(Claim::revision)
        .max()
        .unwrap();
    let cut = SealedCut::at_ceiling(high);
    let before = answers(&db, &cut);
    assert!(!before.is_empty());
    let files = index_files(dir.path());
    db.drop_indexes().unwrap();
    assert_ne!(answers(&db, &cut), before);
    db.rebuild_indexes().unwrap();
    assert_eq!(answers(&db, &cut), before);
    assert_eq!(index_files(dir.path()), files);
}

#[test]
fn tag_values_do_not_change_storage_answers() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    fn seed(tags: Option<(u32, u64)>) -> (tempfile::TempDir, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path()).unwrap();
        let mut claim = place(10, 1, &[true, false]);
        if let Some((id, value)) = tags {
            let mut set = TagSet::new();
            set.insert(TagId(id), value);
            claim = claim.with_tags(set);
        }
        db.merge_claims(vec![claim]).unwrap();
        let bytes = index_files(dir.path());
        (dir, bytes.into_iter().flat_map(|(_, body)| body).collect())
    }
    let (_left, left) = seed(Some((1, 1)));
    let (_right, right) = seed(Some((1, 99)));
    assert_eq!(left, right);
}
