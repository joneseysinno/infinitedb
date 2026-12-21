//! Signed claims (CF11, D-050-63): sign before asserting, check anywhere.
//! A signature stays valid after the database stamps the claim, after a
//! reopen, and after the claim and what it points at cross replicas.

use infinite_db::claim::{Claim, ClaimSignature};
use infinite_db::computation::{ComputationProvenance, InputPin};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::Kind;
use infinite_db::provenance::Provenance;
use infinite_db::signature::{ED25519, SignatureCheck};
use infinite_db::write::Database;

const ALICE: [u8; 32] = [7; 32];
const BOB: [u8; 32] = [9; 32];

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

fn stored(db: &Database, id: u128) -> Claim {
    let mut claims = db.claims_for(NodeId::from_raw(id));
    assert_eq!(claims.len(), 1);
    claims.remove(0)
}

fn checks(db: &Database, claim: &Claim) -> Vec<SignatureCheck> {
    db.verify_signatures(claim)
        .unwrap()
        .into_iter()
        .map(|checked| checked.check)
        .collect()
}

#[test]
fn a_claim_signed_before_it_is_stamped_verifies_after_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open(dir.path()).unwrap();
        let signed = db.sign_ed25519(member(1, b"3 m"), &ALICE).unwrap();
        write(&db, signed);
        assert_eq!(checks(&db, &stored(&db, 1)), [SignatureCheck::Valid]);
    }
    let db = Database::open(dir.path()).unwrap();
    let claim = stored(&db, 1);
    assert_eq!(claim.signatures()[0].scheme, ED25519);
    assert_eq!(checks(&db, &claim), [SignatureCheck::Valid]);
}

#[test]
fn changing_what_the_claim_says_breaks_the_signature() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let signed = db.sign_ed25519(member(1, b"3 m"), &ALICE).unwrap();
    let forged = signed.clone().with_payload(b"30 m".to_vec());
    assert_eq!(checks(&db, &signed), [SignatureCheck::Valid]);
    assert_eq!(checks(&db, &forged), [SignatureCheck::Invalid]);
}

#[test]
fn a_second_signer_leaves_the_first_signature_valid() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let once = db.sign_ed25519(member(1, b"3 m"), &ALICE).unwrap();
    let twice = db.sign_ed25519(once, &BOB).unwrap();
    assert_eq!(
        checks(&db, &twice),
        [SignatureCheck::Valid, SignatureCheck::Valid]
    );
    assert_ne!(twice.signatures()[0].key, twice.signatures()[1].key);
}

#[test]
fn unknown_schemes_and_bad_shapes_are_reported_not_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let claim = member(1, b"3 m").with_signatures(vec![
        ClaimSignature {
            scheme: "pq-dilithium3".into(),
            key: vec![1; 8],
            signature: vec![2; 8],
        },
        ClaimSignature {
            scheme: ED25519.into(),
            key: vec![1; 31],
            signature: vec![2; 64],
        },
    ]);
    write(&db, claim);
    assert_eq!(
        checks(&db, &stored(&db, 1)),
        [SignatureCheck::UnknownScheme, SignatureCheck::Malformed]
    );
}

#[test]
fn signatures_survive_crossing_replicas_with_their_references() {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let a = Database::open(dirs[0].path()).unwrap();
    let b = Database::open(dirs[1].path()).unwrap();
    let c = Database::open(dirs[2].path()).unwrap();
    // Push the replicas' session counters apart so every import re-stamps.
    write(&b, member(90, b"B"));
    write(&c, member(91, b"C"));
    write(&c, member(92, b"C"));
    let source = write(&a, a.sign_ed25519(member(1, b"3 m"), &ALICE).unwrap());
    let derived = member(2, b"area 9 m2").with_provenance(Provenance {
        authoring: None,
        computation: Some(ComputationProvenance {
            inputs: vec![InputPin {
                node: NodeId::from_raw(1),
                revision: source,
            }],
        }),
    });
    write(&a, a.sign_ed25519(derived, &BOB).unwrap());

    let batch = a
        .export_batch(vec![stored(&a, 1), stored(&a, 2)])
        .unwrap();
    b.import_batch(batch).unwrap();
    let batch = b
        .export_batch(vec![stored(&b, 1), stored(&b, 2)])
        .unwrap();
    c.import_batch(batch).unwrap();

    for db in [&a, &b, &c] {
        assert_eq!(checks(db, &stored(db, 1)), [SignatureCheck::Valid]);
        assert_eq!(checks(db, &stored(db, 2)), [SignatureCheck::Valid]);
    }
    // The re-stamped reference still means A's claim.
    let in_c = stored(&c, 2);
    let pin = in_c.provenance().computation.as_ref().unwrap().inputs[0].revision;
    assert_eq!(pin, stored(&c, 1).revision());
    assert_ne!(pin, source, "C numbers it in its own session");
}
