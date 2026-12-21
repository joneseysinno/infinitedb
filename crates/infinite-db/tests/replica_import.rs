//! Claims crossing replicas (CF2, D-050-62): every revision is re-stamped
//! into a local session minted for its true writer, and each claim keeps
//! its origin. Two replicas whose session counters collide never mix their
//! writers up.

use infinite_db::EngineError;
use infinite_db::claim::Claim;
use infinite_db::claim_codec::encode_claim;
use infinite_db::computation::{ComputationProvenance, InputPin};
use infinite_db::hlc::SessionId;
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::Kind;
use infinite_db::provenance::Provenance;
use infinite_db::replica::{ImportBatch, Writer};
use infinite_db::write::Database;

fn write(db: &Database, claim: Claim) -> RevisionId {
    let session = db.open_session().unwrap();
    let revision = db.assert_claim(&session, claim).unwrap();
    db.commit(&session).unwrap();
    revision
}

fn member(id: u128, payload: &[u8]) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(payload.to_vec())
}

fn all(db: &Database, id: u128) -> Vec<Claim> {
    db.claims_for(NodeId::from_raw(id))
}

fn export(db: &Database, id: u128) -> ImportBatch {
    db.export_batch(all(db, id)).unwrap()
}

#[test]
fn colliding_session_ids_stay_two_writers() {
    let a_dir = tempfile::tempdir().unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let a = Database::open(a_dir.path()).unwrap();
    let b = Database::open(b_dir.path()).unwrap();
    let from_a = write(&a, member(1, b"A says 3 m"));
    let from_b = write(&b, member(1, b"B says 4 m"));
    assert_eq!(
        from_a.session(),
        from_b.session(),
        "fresh replicas mint the same first session"
    );
    assert_ne!(a.replica_id().unwrap(), b.replica_id().unwrap());

    b.import_batch(export(&a, 1)).unwrap();
    let claims = all(&b, 1);
    assert_eq!(claims.len(), 2, "both writers' claims are kept");
    let imported = claims
        .iter()
        .find(|claim| claim.payload() == b"A says 3 m")
        .unwrap();
    assert_ne!(imported.session().0, from_a.session(), "re-stamped");
    let origin = imported
        .origin()
        .expect("an imported claim keeps its origin");
    assert_eq!(origin.origin, a.replica_id().unwrap().0);
    assert_eq!(origin.stamp, from_a);
    assert_eq!(
        b.writer_of(imported.session()).unwrap(),
        Writer {
            replica: a.replica_id().unwrap(),
            session: SessionId(from_a.session()),
        }
    );
    // Time and sequence are kept; only the session changes.
    assert_eq!(
        imported.revision().stamp().physical_ms,
        from_a.stamp().physical_ms
    );
    assert_eq!(imported.revision().sequence(), from_a.sequence());
}

#[test]
fn a_resent_batch_is_a_no_op_even_after_a_reopen() {
    let a_dir = tempfile::tempdir().unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let a = Database::open(a_dir.path()).unwrap();
    write(&a, member(1, b"3 m"));
    {
        let b = Database::open(b_dir.path()).unwrap();
        b.import_batch(export(&a, 1)).unwrap();
        b.import_batch(export(&a, 1)).unwrap();
        assert_eq!(all(&b, 1).len(), 1);
    }
    let b = Database::open(b_dir.path()).unwrap();
    b.import_batch(export(&a, 1)).unwrap();
    assert_eq!(all(&b, 1).len(), 1, "the writer map survives a reopen");
}

#[test]
fn one_writer_reached_by_two_paths_lands_once() {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let a = Database::open(dirs[0].path()).unwrap();
    let b = Database::open(dirs[1].path()).unwrap();
    let c = Database::open(dirs[2].path()).unwrap();
    write(&b, member(9, b"B's own, to use up a session"));
    write(&a, member(1, b"3 m"));
    b.import_batch(export(&a, 1)).unwrap();
    // A to C directly, and A to B to C.
    c.import_batch(export(&a, 1)).unwrap();
    c.import_batch(export(&b, 1)).unwrap();
    let claims = all(&c, 1);
    assert_eq!(claims.len(), 1, "{claims:?}");
    assert_eq!(
        claims[0].origin().unwrap().origin,
        a.replica_id().unwrap().0
    );
}

#[test]
fn a_claim_coming_home_gets_its_own_stamp_back() {
    let a_dir = tempfile::tempdir().unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let a = Database::open(a_dir.path()).unwrap();
    let b = Database::open(b_dir.path()).unwrap();
    write(&b, member(9, b"B's own"));
    let original = write(&a, member(1, b"3 m"));
    b.import_batch(export(&a, 1)).unwrap();
    a.import_batch(export(&b, 1)).unwrap();
    let claims = all(&a, 1);
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].revision(), original);
    assert_eq!(claims[0].origin(), None);
}

#[test]
fn references_follow_the_writer_they_point_at() {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let a = Database::open(dirs[0].path()).unwrap();
    let b = Database::open(dirs[1].path()).unwrap();
    let c = Database::open(dirs[2].path()).unwrap();
    write(&c, member(9, b"C's own"));
    write(&c, member(9, b"C's own again"));
    write(&a, member(1, b"3 m"));
    b.import_batch(export(&a, 1)).unwrap();
    // B derives a claim from A's, pinning it by B's local revision.
    let in_b = all(&b, 1)[0].revision();
    write(
        &b,
        member(2, b"area 9 m2").with_provenance(Provenance {
            authoring: None,
            computation: Some(ComputationProvenance {
                inputs: vec![InputPin {
                    node: NodeId::from_raw(1),
                    revision: in_b,
                }],
            }),
        }),
    );
    // C hears of A's claim from A, and of the derived claim from B.
    c.import_batch(export(&a, 1)).unwrap();
    c.import_batch(export(&b, 2)).unwrap();
    let from_a = all(&c, 1).remove(0);
    let derived = all(&c, 2).remove(0);
    assert_eq!(
        derived.provenance().computation.as_ref().unwrap().inputs[0].revision,
        from_a.revision(),
        "the pin points at C's copy of A's claim"
    );
}

#[test]
fn the_origin_form_is_the_claim_as_its_writer_wrote_it() {
    let a_dir = tempfile::tempdir().unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let a = Database::open(a_dir.path()).unwrap();
    let b = Database::open(b_dir.path()).unwrap();
    write(&b, member(9, b"B's own"));
    write(&a, member(1, b"3 m"));
    b.import_batch(export(&a, 1)).unwrap();
    let in_a = all(&a, 1).remove(0);
    let in_b = all(&b, 1).remove(0);
    assert_ne!(encode_claim(&in_a), encode_claim(&in_b));
    assert_eq!(b.origin_form(&in_b).unwrap(), in_a);
}

#[test]
fn a_batch_must_name_every_writer() {
    let a_dir = tempfile::tempdir().unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let a = Database::open(a_dir.path()).unwrap();
    let b = Database::open(b_dir.path()).unwrap();
    write(&a, member(1, b"3 m"));
    let mut batch = export(&a, 1);
    batch.writers.clear();
    let err = b.import_batch(batch).unwrap_err();
    assert!(matches!(err, EngineError::UnknownWriter { .. }), "{err:?}");
    assert!(all(&b, 1).is_empty());
}
