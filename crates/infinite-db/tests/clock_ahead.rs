//! An edit is seen whatever the computer's clock did before it (D-050-75).

use std::time::{SystemTime, UNIX_EPOCH};

use infinite_db::{Claim, Database, HlcStamp, Kind, NodeId, ReadView, RevisionId, SpaceId};

const DAY_MS: u64 = 86_400_000;

fn note(text: &[u8]) -> Claim {
    Claim::new(
        NodeId::from_raw(1),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("note"),
    )
    .with_payload(text.to_vec())
}

/// The claim a session wrote while the clock was a day fast.
fn from_a_fast_clock() -> Claim {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    note(b"fast").at_revision(RevisionId::from_stamp(HlcStamp {
        physical_ms: now.as_millis() as u64 + DAY_MS,
        logical: 3,
        session: 900,
        sequence: 1,
    }))
}

fn latest(db: &Database) -> Vec<u8> {
    let claim = db.fetch_latest(NodeId::from_raw(1), ReadView::Live);
    claim.unwrap().payload().to_vec()
}

fn edit(db: &Database, session: &infinite_db::WriteSession, text: &[u8]) {
    db.assert_claim(session, note(text)).unwrap();
    let outcome = db.commit(session).unwrap();
    assert_eq!(outcome.superseded, []);
    assert_eq!(latest(db), text);
}

#[test]
fn edits_after_a_fast_clock_are_seen() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let early = db.open_session().unwrap();
    db.merge_claims(vec![from_a_fast_clock()]).unwrap();
    assert_eq!(latest(&db), b"fast");
    edit(&db, &early, b"session opened before");
    edit(&db, &db.open_session().unwrap(), b"session opened after");
    edit(&db, &early, b"and the first again");
    drop(early);
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    edit(&db, &db.open_session().unwrap(), b"after a restart");
}

#[test]
fn a_branch_edit_is_seen_over_a_claim_from_a_fast_clock() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.merge_claims(vec![from_a_fast_clock()]).unwrap();
    let branch = db.fork_branch("draft", [SpaceId(1)].into()).unwrap();
    db.append_branch(branch, vec![note(b"draft")]).unwrap();
    let view = db.branch_view(branch).unwrap();
    let seen = db
        .fetch_latest(NodeId::from_raw(1), ReadView::Branch(&view))
        .unwrap();
    assert_eq!(seen.payload(), b"draft");
}

/// Stamps have 48 bits for the time. A claim at the end of them would leave
/// none for the edits after it, which would then sort before everything.
#[test]
fn a_claim_that_would_use_up_the_clock_is_refused() {
    use infinite_db::validate::MAX_STAMP_MS;
    let dir = tempfile::tempdir().unwrap();
    let (from, to) = (dir.path().join("a"), dir.path().join("b"));
    let from = Database::open(from).unwrap();
    edit(&from, &from.open_session().unwrap(), b"sent");
    let stamped = |physical_ms| {
        let claim = from.export_claims().pop().unwrap();
        let stamp = claim.revision().stamp();
        claim.at_revision(RevisionId::from_stamp(HlcStamp {
            physical_ms,
            ..stamp
        }))
    };
    let db = Database::open(&to).unwrap();
    for ms in [MAX_STAMP_MS + 1, (1 << 48) - 1] {
        let batch = from.export_batch(vec![stamped(ms)]).unwrap();
        assert!(db.import_batch(batch).is_err());
        assert!(db.merge_claims(vec![stamped(ms)]).is_err());
    }
    edit(&db, &db.open_session().unwrap(), b"not harmed");
    let batch = from.export_batch(vec![stamped(MAX_STAMP_MS)]).unwrap();
    db.import_batch(batch).unwrap();
    edit(&db, &db.open_session().unwrap(), b"above the last allowed");
    drop(db);
    assert_eq!(
        latest(&Database::open(&to).unwrap()),
        b"above the last allowed"
    );
}
