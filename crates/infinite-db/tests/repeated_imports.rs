//! Importing again from the same writer (D-050-65). What an import adds is
//! in no cut and behind no feed cursor taken before it, however the claims
//! arrive, and every reference still names the same revision.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use infinite_db::EngineError;
use infinite_db::claim::Claim;
use infinite_db::computation::{ComputationProvenance, InputPin};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::Kind;
use infinite_db::provenance::Provenance;
use infinite_db::replica::ImportBatch;
use infinite_db::sealed_cut::ReadView;
use infinite_db::session::WriteSession;
use infinite_db::write::Database;

const SCOPE: SpaceId = SpaceId(1);

struct Db {
    db: Database,
    dir: tempfile::TempDir,
}

impl std::ops::Deref for Db {
    type Target = Database;
    fn deref(&self) -> &Database {
        &self.db
    }
}

impl Db {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path()).unwrap();
        Self { db, dir }
    }

    fn reopen(self) -> Self {
        let Self { db, dir } = self;
        drop(db);
        let db = Database::open(dir.path()).unwrap();
        Self { db, dir }
    }

    fn put(&self, session: &WriteSession, claim: Claim) -> RevisionId {
        let revision = self.assert_claim(session, claim).unwrap();
        self.commit(session).unwrap();
        revision
    }

    /// The stored claims of `ids`, packaged for another replica.
    fn send(&self, ids: &[u128]) -> ImportBatch {
        let claims = ids.iter().flat_map(|id| self.claims_for(node(*id)));
        self.export_batch(claims.collect()).unwrap()
    }

    fn only(&self, id: u128) -> Claim {
        let mut claims = self.claims_for(node(id));
        assert_eq!(claims.len(), 1, "{claims:?}");
        claims.remove(0)
    }
}

fn node(id: u128) -> NodeId {
    NodeId::from_raw(id)
}

fn member(id: u128, payload: &[u8]) -> Claim {
    Claim::new(node(id), RevisionId::ZERO, SCOPE, Kind::new("member"))
        .with_payload(payload.to_vec())
}

/// A claim computed from revision `input` of node `of`.
fn derived(id: u128, of: u128, input: RevisionId) -> Claim {
    member(id, b"derived").with_provenance(Provenance {
        authoring: None,
        computation: Some(ComputationProvenance {
            inputs: vec![InputPin {
                node: node(of),
                revision: input,
            }],
        }),
    })
}

fn input_of(claim: &Claim) -> RevisionId {
    claim.provenance().computation.as_ref().unwrap().inputs[0].revision
}

fn ids(claims: Vec<Claim>) -> Vec<u128> {
    let mut ids: Vec<u128> = claims.iter().map(|claim| claim.id().raw()).collect();
    ids.sort_unstable();
    ids
}

#[test]
fn a_second_import_leaves_earlier_cuts_and_cursors_alone() {
    let (a, b) = (Db::new(), Db::new());
    let session = a.open_session().unwrap();
    a.put(&session, member(1, b"one"));
    a.put(&session, member(3, b"three"));
    b.import_batch(a.send(&[3])).unwrap();

    let cut = b.read().cut();
    let cursor = b.read().version_vector().clone();
    let before = b.query_cut_scope(&cut, SCOPE);
    assert_eq!(ids(before.clone()), [3]);

    // Older and newer than what is here, and a new revision of it.
    a.put(&session, member(3, b"three again"));
    a.put(&session, member(4, b"four"));
    b.import_batch(a.send(&[1, 3, 4])).unwrap();

    assert_eq!(b.query_cut_scope(&cut, SCOPE), before);
    assert_eq!(b.history(node(3), ReadView::Sealed(&cut)).len(), 1);
    let mut feed = b.subscribe(&cursor).unwrap();
    assert_eq!(ids(feed.next_chunk(100)), [1, 3, 4]);
    let now = b.query_cut_scope(&b.read().cut(), SCOPE);
    assert_eq!(ids(now), [1, 3, 4]);
    assert_eq!(
        b.claims_for(node(3)).last().unwrap().payload(),
        b"three again"
    );

    let b = b.reopen();
    assert_eq!(b.query_cut_scope(&cut, SCOPE), before);
    let mut feed = b.subscribe(&cursor).unwrap();
    assert_eq!(ids(feed.next_chunk(100)), [1, 3, 4]);
}

#[test]
fn claims_from_every_import_are_recognised_when_sent_again() {
    let (a, b, c) = (Db::new(), Db::new(), Db::new());
    let session = a.open_session().unwrap();
    let first = a.put(&session, member(1, b"one"));
    b.import_batch(a.send(&[1])).unwrap();
    let second = a.put(&session, derived(2, 1, first));
    b.import_batch(a.send(&[1, 2])).unwrap();
    let b = b.reopen();
    a.put(&session, derived(3, 2, second));
    b.import_batch(a.send(&[1, 2, 3])).unwrap();

    let cursor = b.read().version_vector().clone();
    b.import_batch(a.send(&[1, 2, 3])).unwrap();
    assert_eq!(b.read().version_vector(), &cursor, "nothing was new");
    // Each input still names the copy it was computed from.
    assert_eq!(input_of(&b.only(2)), b.only(1).revision());
    assert_eq!(input_of(&b.only(3)), b.only(2).revision());
    for id in [1, 2, 3] {
        assert_eq!(b.origin_form(&b.only(id)).unwrap(), a.only(id));
        assert_eq!(
            b.writer_of(b.only(id).session()).unwrap().session,
            session.id()
        );
    }

    // The copies in B are one writer's to everyone else too.
    c.import_batch(b.send(&[1, 2, 3])).unwrap();
    c.import_batch(a.send(&[1, 2, 3])).unwrap();
    a.import_batch(b.send(&[1, 2, 3])).unwrap();
    for id in [1, 2, 3] {
        assert_eq!(c.origin_form(&c.only(id)).unwrap(), a.only(id));
    }
}

#[test]
fn a_reference_that_arrives_before_its_target_can_be_located() {
    let (a, b) = (Db::new(), Db::new());
    let session = a.open_session().unwrap();
    let first = a.put(&session, member(1, b"one"));
    a.put(&session, derived(2, 1, first));
    b.import_batch(a.send(&[2])).unwrap();
    let pin = input_of(&b.only(2));
    assert_eq!(b.locate_revision(node(1), pin).unwrap(), None);
    let cut = b.read().cut();

    b.import_batch(a.send(&[1])).unwrap();
    let target = b.only(1).revision();
    assert_eq!(b.locate_revision(node(1), pin).unwrap(), Some(target));
    assert_eq!(b.locate_revision(node(1), target).unwrap(), Some(target));
    assert_eq!(b.locate_revision(node(2), pin).unwrap(), None);
    assert_eq!(ids(b.query_cut_scope(&cut, SCOPE)), [2]);
    // Sent again, the claim is known though its target has moved.
    b.import_batch(a.send(&[1, 2])).unwrap();
    assert_eq!(b.origin_form(&b.only(2)).unwrap(), a.only(2));
}

#[test]
fn this_replicas_own_lost_claim_comes_back_as_new() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let (a, b) = (Db::new(), Db::new());
    // A copy of A from before its second claim, as a restored backup is.
    let session = a.open_session().unwrap();
    a.put(&session, member(1, b"one"));
    let id = a.replica_id().unwrap();
    let old = a.export_claims();
    a.put(&session, member(2, b"two"));
    b.import_batch(a.send(&[1, 2])).unwrap();
    let restored = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(restored.path().join("meta")).unwrap();
    std::fs::write(
        restored.path().join("meta/replica_id.bin"),
        id.0.to_le_bytes(),
    )
    .unwrap();
    {
        let db = Database::open(restored.path()).unwrap();
        db.merge_claims(old).unwrap();
    }
    let restored = Db {
        db: Database::open(restored.path()).unwrap(),
        dir: restored,
    };
    assert_eq!(restored.replica_id().unwrap(), id);
    let cut = restored.read().cut();
    restored.import_batch(b.send(&[1, 2])).unwrap();
    assert_eq!(restored.only(1), a.only(1));
    assert_eq!(restored.origin_form(&restored.only(2)).unwrap(), a.only(2));
    assert_eq!(ids(restored.query_cut_scope(&cut, SCOPE)), [1]);
    let restored = restored.reopen();
    restored.import_batch(b.send(&[1, 2])).unwrap();
    assert_eq!(restored.origin_form(&restored.only(2)).unwrap(), a.only(2));
}

#[test]
fn a_changed_claim_is_refused_whichever_import_brought_it() {
    let (a, b) = (Db::new(), Db::new());
    let session = a.open_session().unwrap();
    a.put(&session, member(1, b"one"));
    b.import_batch(a.send(&[1])).unwrap();
    a.put(&session, member(2, b"two"));
    b.import_batch(a.send(&[2])).unwrap();
    a.put(&session, member(3, b"three"));
    for id in [1, 2] {
        let mut batch = a.send(&[3, id]);
        batch.claims[1] = batch.claims[1].clone().with_payload(b"forged".to_vec());
        let err = b.import_batch(batch).unwrap_err();
        assert!(matches!(err, EngineError::TwinRevision { .. }), "{err:?}");
        let mut batch = a.send(&[3, 3]);
        batch.claims[1] = batch.claims[1].clone().with_payload(b"forged".to_vec());
        let err = b.import_batch(batch).unwrap_err();
        assert!(matches!(err, EngineError::TwinRevision { .. }), "{err:?}");
        assert!(b.claims_for(node(3)).is_empty(), "nothing is written");
    }
}

/// Cuts taken while an import runs hold all of it or none, and never change.
#[test]
fn a_cut_during_an_import_holds_all_of_it_or_none() {
    let (a, b) = (Db::new(), Db::new());
    let one = a.open_session().unwrap();
    let two = a.open_session().unwrap();
    let b = Arc::new(b);
    let done = Arc::new(AtomicBool::new(false));
    let reader = {
        let (b, done) = (Arc::clone(&b), Arc::clone(&done));
        std::thread::spawn(move || {
            let mut taken = Vec::new();
            while !done.load(Ordering::SeqCst) {
                let cut = b.read().cut();
                let seen = b.query_cut_scope(&cut, SCOPE).len();
                assert_eq!(seen % 40, 0, "part of an import");
                if taken.last().is_none_or(|(_, last)| *last != seen) {
                    taken.push((cut, seen));
                }
            }
            taken
        })
    };
    for round in 0..30u128 {
        let new: Vec<u128> = (round * 40..round * 40 + 40).map(|id| id + 1).collect();
        for id in &new {
            let session = if id % 2 == 0 { &one } else { &two };
            a.assert_claim(session, member(*id, b"x")).unwrap();
        }
        a.commit(&one).unwrap();
        a.commit(&two).unwrap();
        b.import_batch(a.send(&new)).unwrap();
    }
    done.store(true, Ordering::SeqCst);
    for (cut, seen) in reader.join().unwrap() {
        assert_eq!(b.query_cut_scope(&cut, SCOPE).len(), seen);
    }
}
