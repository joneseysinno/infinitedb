//! Commit notes (D-050-68, SES feedback F-20).

use infinite_db::commit_note::MAX_NOTE_BYTES;
use infinite_db::{
    Claim, CommitNote, EngineError, InfiniteDb, Kind, NodeId, ReadView, RevisionId, SpaceId,
    StoredNote, VersionVector, WriteSession,
};

fn put(db: &InfiniteDb, session: &WriteSession, id: u128) -> RevisionId {
    db.assert_claim(
        session,
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::ZERO,
            SpaceId(1),
            Kind::new("member"),
        ),
    )
    .unwrap()
}

#[test]
fn a_note_is_found_from_any_revision_of_its_commit_and_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let plain = put(&db, &session, 1);
    db.commit(&session).unwrap();
    let first = put(&db, &session, 2);
    let second = put(&db, &session, 3);
    let (outcome, id) = db
        .commit_with(&session, &CommitNote::new("aj: issue the calc"))
        .unwrap();
    let sid = session.id();
    drop(session);

    let check = |db: &InfiniteDb| {
        assert_eq!(db.commit_note(sid, plain).unwrap(), None);
        for revision in [first, second] {
            let note = db.commit_note(sid, revision).unwrap().unwrap();
            assert_eq!(note.id, id);
            assert_eq!(note.revision, outcome.checkpoint.last_revision);
            assert_eq!(note.note.payload, b"aj: issue the calc");
        }
    };
    check(&db);
    drop(db);
    check(&InfiniteDb::open(dir.path()).unwrap());
}

#[test]
fn a_request_finds_its_answer_through_the_cause() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let commit = |id: u128, note: CommitNote| {
        let session = db.open_session().unwrap();
        put(&db, &session, id);
        db.commit_with(&session, &note).unwrap().1
    };
    let asked = commit(1, CommitNote::new("prepare a draft invoice"));
    assert!(db.commits_caused_by(asked).unwrap().is_empty());
    let draft = commit(2, CommitNote::new("draft").because_of(asked));
    let told = commit(3, CommitNote::new("told aj").because_of(asked));
    let paid = commit(4, CommitNote::new("paid").because_of(draft));

    let ids = |cause| -> Vec<NodeId> {
        let notes = db.commits_caused_by(cause).unwrap();
        notes.iter().map(|note| note.id).collect()
    };
    assert_eq!(ids(asked), [draft, told]);
    assert_eq!(ids(draft), [paid]);
}

#[test]
fn a_note_arrives_with_its_commit_in_the_feed_and_in_another_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path().join("a")).unwrap();
    let session = db.open_session().unwrap();
    put(&db, &session, 1);
    let (_, cause) = db.commit_with(&session, &CommitNote::new("one")).unwrap();
    put(&db, &session, 2);
    let (_, id) = db
        .commit_with(&session, &CommitNote::new("two").because_of(cause))
        .unwrap();

    let mut feed = db.subscribe(&VersionVector::new()).unwrap();
    let chunk = feed.next_chunk(usize::MAX);
    let notes: Vec<StoredNote> = chunk.iter().filter_map(StoredNote::from_claim).collect();
    assert_eq!(notes.len(), 2);
    assert_eq!(notes[1].id, id);

    let other = InfiniteDb::open(dir.path().join("b")).unwrap();
    let batch = db.inner().export_batch(chunk).unwrap();
    other.inner().import_batch(batch).unwrap();
    let there = other.commits_caused_by(cause).unwrap();
    assert_eq!(there.len(), 1);
    assert_eq!(there[0].note.payload, b"two");
}

#[test]
fn a_note_needs_a_change_and_a_limit() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    assert!(db.commit_with(&session, &CommitNote::new("no")).is_err());
    put(&db, &session, 1);
    let long = CommitNote::new(vec![0; MAX_NOTE_BYTES + 1]);
    assert!(matches!(
        db.commit_with(&session, &long),
        Err(EngineError::Validation(_))
    ));
    // The change is still pending, and commits with a note that fits.
    db.commit_with(&session, &CommitNote::new(vec![0; MAX_NOTE_BYTES]))
        .unwrap();
    assert!(
        db.fetch_latest(NodeId::from_raw(1), ReadView::Live)
            .is_some()
    );
}

#[cfg(feature = "fault-injection")]
#[test]
fn a_retried_commit_has_one_note() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let session = db.open_session().unwrap();
    let revision = put(&db, &session, 1);
    db.inner().testing_fail_next_sync();
    let note = CommitNote::new("why");
    assert!(db.commit_with(&session, &note).is_err());
    let (_, id) = db.commit_with(&session, &note).unwrap();
    assert_eq!(
        db.commit_note(session.id(), revision).unwrap().unwrap().id,
        id
    );
    let notes = db.live_ids(infinite_db::NOTE_SCOPE, None, ReadView::Live);
    assert_eq!(notes, [id]);
}
