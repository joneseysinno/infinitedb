//! Finished sessions fold out of the version vector (D-050-45).
//!
//! A vector names only the sessions open when it was captured; every
//! finished session below `folded_below` is admitted in full. These tests pin
//! that folding keeps cuts exact: a cut taken before a session finishes sees
//! the same claims afterwards, a session minted after the cut stays out, and
//! all of it survives reopen and the byte encodings.

use std::time::Duration;

use infinite_db::session::VersionVector;
use infinite_db::{Claim, Database, Kind, NodeId, RevisionId, SealedCut, SessionId, SpaceId};

fn member(id: u128, payload: u8) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![payload])
}

fn payloads(db: &Database, cut: &SealedCut) -> Vec<(u128, u8)> {
    db.query_cut(cut)
        .into_iter()
        .map(|claim| (claim.id().raw(), claim.payload()[0]))
        .collect()
}

#[test]
fn finished_sessions_leave_the_vector() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    for i in 0..200u32 {
        let session = db.open_session().unwrap();
        db.assert_claim(&session, member(u128::from(i) + 1, 1))
            .unwrap();
        db.commit(&session).unwrap();
    }
    let vector = db.capture_version_vector();
    assert!(
        vector.len() <= 2,
        "only open sessions are named, got {}",
        vector.len()
    );
    assert!(vector.folded_below() > 200);
    let cut = db.read().seal(Duration::from_secs(5)).unwrap();
    assert_eq!(
        db.query_cut(&cut).len(),
        200,
        "folded sessions are admitted"
    );
}

#[test]
fn a_cut_taken_before_a_session_folds_sees_the_same_claims_after() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let early = db.open_session().unwrap();
    db.assert_claim(&early, member(1, 1)).unwrap();
    db.commit(&early).unwrap();
    let open = db.open_session().unwrap();
    db.assert_claim(&open, member(2, 1)).unwrap();
    db.commit(&open).unwrap();
    drop(early);

    let before = db.read().seal(Duration::from_secs(5)).unwrap();
    let seen = payloads(&db, &before);
    assert_eq!(seen, vec![(1, 1), (2, 1)]);
    let saved = before.vector().encode();

    // The open session writes again and then finishes, so it folds. A new
    // session, minted after the cut, writes too.
    db.assert_claim(&open, member(2, 2)).unwrap();
    db.assert_claim(&open, member(3, 1)).unwrap();
    db.commit(&open).unwrap();
    let open_id = open.id();
    open.close().unwrap();
    let late = db.open_session().unwrap();
    db.assert_claim(&late, member(4, 1)).unwrap();
    db.commit(&late).unwrap();
    drop(late);

    assert!(db.capture_version_vector().is_folded(open_id));
    assert!(
        !before.vector().is_folded(open_id),
        "the cut still names it"
    );
    assert_eq!(payloads(&db, &before), seen, "the cut is repeatable");
    let mut at = 0;
    let decoded = VersionVector::decode_from(&saved, &mut at).unwrap();
    assert_eq!(at, saved.len());
    assert_eq!(&decoded, before.vector());
    assert_eq!(
        payloads(&db, &SealedCut::from_vector(decoded.clone())),
        seen,
        "the saved cut is repeatable"
    );

    // And after reopen, where every session on disk folds.
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(payloads(&db, &SealedCut::from_vector(decoded)), seen);
    let now = db.read().seal(Duration::from_secs(5)).unwrap();
    assert_eq!(payloads(&db, &now), vec![(1, 1), (2, 2), (3, 1), (4, 1)]);
}

#[test]
fn a_session_minted_after_a_cut_is_never_admitted_by_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let first = db.open_session().unwrap();
    db.assert_claim(&first, member(1, 1)).unwrap();
    db.commit(&first).unwrap();
    drop(first);
    let cut = db.read().seal(Duration::from_secs(5)).unwrap();
    for i in 0..20u8 {
        let session = db.open_session().unwrap();
        assert!(
            !cut.vector().is_folded(session.id()),
            "a session minted after the cut is outside it"
        );
        db.assert_claim(&session, member(10 + u128::from(i), i))
            .unwrap();
        db.commit(&session).unwrap();
    }
    assert_eq!(payloads(&db, &cut), vec![(1, 1)]);
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(payloads(&db, &cut), vec![(1, 1)]);
    let session = db.open_session().unwrap();
    assert!(!db.capture_version_vector().is_folded(session.id()));
    assert!(!cut.vector().is_folded(session.id()));
}

#[test]
fn as_of_reads_see_the_vector_of_their_commit_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let mut cuts = Vec::new();
    for i in 0..30u8 {
        let session = db.open_session().unwrap();
        db.assert_claim(&session, member(1, i)).unwrap();
        db.assert_claim(&session, member(2 + u128::from(i), i))
            .unwrap();
        db.commit(&session).unwrap();
        drop(session);
        let cut = db.read().seal(Duration::from_secs(5)).unwrap();
        cuts.push((cut.vector().clone(), payloads(&db, &cut)));
    }
    db.checkpoint().unwrap();
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    for (vector, seen) in cuts {
        assert_eq!(payloads(&db, &SealedCut::from_vector(vector)), seen);
    }
}

#[test]
fn an_unfolded_vector_keeps_the_original_bytes() {
    let mut vector = VersionVector::new();
    vector.insert(SessionId(3), RevisionId::legacy(7));
    let bytes = vector.encode();
    let mut old = Vec::new();
    old.extend_from_slice(&1u32.to_le_bytes());
    old.extend_from_slice(&3u32.to_le_bytes());
    old.extend_from_slice(&RevisionId::legacy(7).stamp().pack().to_le_bytes());
    assert_eq!(bytes, old, "nothing folded writes the pre-fold layout");
    let mut at = 0;
    assert_eq!(VersionVector::decode_from(&old, &mut at).unwrap(), vector);

    let folded = vector.clone().with_folded(9, RevisionId::legacy(40));
    let bytes = folded.encode();
    let mut at = 0;
    let back = VersionVector::decode_from(&bytes, &mut at).unwrap();
    assert_eq!(back, folded);
    assert!(back.is_folded(SessionId(5)));
    assert!(
        !back.is_folded(SessionId(3)),
        "a named session is not folded"
    );
    assert!(
        !back.is_folded(SessionId(9)),
        "the boundary itself is not folded"
    );
    assert!(
        !back.is_folded(SessionId(0)),
        "the global session never folds"
    );
    assert!(back.admits(SessionId(5), RevisionId::legacy(1_000)));
    assert!(back.admits(SessionId(3), RevisionId::legacy(7)));
    assert!(!back.admits(SessionId(3), RevisionId::legacy(8)));
    assert!(!back.admits(SessionId(12), RevisionId::legacy(1)));
    assert_eq!(back.fetch_ceiling(), RevisionId::legacy(40));

    // A count that claims more entries than the bytes hold is refused.
    let mut short = Vec::new();
    short.extend_from_slice(&1000u32.to_le_bytes());
    let mut at = 0;
    assert!(VersionVector::decode_from(&short, &mut at).is_err());
}
