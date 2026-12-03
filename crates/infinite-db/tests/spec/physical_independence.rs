//! INV-HISTORY-PHYSICAL-INDEPENDENCE and INV-CLAIM-APPEND-ONLY.
//!
//! Compaction and a different shard count change where claims sit. They do not
//! change the claim bytes.

use infinite_db::catalog::CompactionPolicy;
use infinite_db::claim_codec::encode_claim;
use infinite_db::{Claim, Database, Kind, NodeId, OpenOptions, RevisionId, SpaceId};

#[test]
fn compaction_and_resharding_preserve_claim_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions {
        shard_count: 8,
        ..OpenOptions::default()
    };
    let db = Database::open_with(dir.path(), options).unwrap();
    let session = db.open_session().unwrap();
    let claims: Vec<_> = (0..40u128)
        .map(|id| {
            Claim::new(
                NodeId::from_raw(id),
                RevisionId::ZERO,
                SpaceId(1),
                Kind::new("member"),
            )
            .with_payload(vec![id as u8, 7])
        })
        .collect();
    db.import_claims(&session, claims).unwrap();
    let durable = db.sync_session_wal(&session).unwrap();
    db.commit_session_intent(&session, &durable).unwrap();
    db.seal().unwrap();

    let before = canon(&db.export_claims());
    let keys_before = keys(&db.export_claims());
    db.compact(CompactionPolicy::KeepAll).unwrap();
    assert_eq!(canon(&db.export_claims()), before);
    assert_eq!(keys(&db.export_claims()), keys_before);

    let moved = tempfile::tempdir().unwrap();
    let reshaped = OpenOptions {
        shard_count: 3,
        ..OpenOptions::default()
    };
    let other = Database::open_with(moved.path(), reshaped).unwrap();
    other.merge_claims(db.export_claims()).unwrap();
    other.seal().unwrap();
    other.compact(CompactionPolicy::KeepAll).unwrap();
    assert_eq!(canon(&other.export_claims()), before);
    assert_eq!(keys(&other.export_claims()), keys_before);
    let counts = other.occupancy();
    assert_eq!(counts.iter().sum::<usize>(), 40);
    assert!(counts.iter().any(|count| *count != counts[0]));
}

fn canon(claims: &[Claim]) -> Vec<u8> {
    let mut owned = claims.to_vec();
    owned.sort_by_key(|claim| (claim.id(), claim.revision()));
    owned.iter().flat_map(encode_claim).collect()
}

fn keys(claims: &[Claim]) -> Vec<(NodeId, RevisionId)> {
    let mut keys: Vec<_> = claims.iter().map(Claim::residence_key).collect();
    keys.sort();
    keys
}
