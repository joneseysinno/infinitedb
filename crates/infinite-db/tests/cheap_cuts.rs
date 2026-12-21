//! Cuts, feed cursors and scope commits (D-050-64, feedback F-14 to F-16).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use infinite_db::{
    Claim, Database, Kind, NodeId, ReadView, RevisionId, SealedCut, SpaceId, VersionVector,
    WriteSession,
};

const A: SpaceId = SpaceId(1);
const B: SpaceId = SpaceId(2);

fn put(id: u128, scope: SpaceId, value: u64) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        scope,
        Kind::new("member"),
    )
    .with_payload(value.to_le_bytes().to_vec())
}

fn commit_in(db: &Database, session: &WriteSession, claims: Vec<Claim>) {
    for claim in claims {
        db.assert_claim(session, claim).unwrap();
    }
    db.commit(session).unwrap();
}

/// One session per commit, as SES writes.
fn commit(db: &Database, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    commit_in(db, &session, claims);
}

fn value_at(db: &Database, id: u128, cut: &SealedCut) -> u64 {
    db.fetch_latest(NodeId::from_raw(id), ReadView::Sealed(cut))
        .map_or(0, |claim| {
            u64::from_le_bytes(claim.payload().try_into().unwrap())
        })
}

#[test]
fn a_cut_holds_whole_commits_and_what_came_before_them() {
    const FIRST: u128 = 100;
    const LAST: u128 = 2_099;
    const AFTER: u128 = 5_000;
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (db, stop) = (Arc::clone(&db), Arc::clone(&stop));
        std::thread::spawn(move || {
            // `effect` has the lower session id half of the time, so a
            // capture that reads sessions in id order meets both orders.
            let sessions = [db.open_session().unwrap(), db.open_session().unwrap()];
            for round in 1..=30u64 {
                let (cause, effect) = match round % 2 {
                    0 => (&sessions[0], &sessions[1]),
                    _ => (&sessions[1], &sessions[0]),
                };
                let batch = (FIRST..=LAST).map(|id| put(id, A, round)).collect();
                commit_in(&db, cause, batch);
                commit_in(&db, effect, vec![put(AFTER, B, round)]);
            }
            stop.store(true, Ordering::SeqCst);
        })
    };
    while !stop.load(Ordering::SeqCst) {
        let cut = db.read().cut();
        let (first, last) = (value_at(&db, FIRST, &cut), value_at(&db, LAST, &cut));
        let after = value_at(&db, AFTER, &cut);
        assert_eq!(first, last, "a cut split a commit");
        assert!(after <= last, "a cut has {after} without {after}'s cause");
    }
    writer.join().unwrap();
}

#[test]
fn a_cut_repeats_and_a_seal_does_not_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    commit(&db, vec![put(1, A, 1)]);
    let txn = db.read();
    let cut = txn.cut();
    // Would fail the next checkpoint, whoever asks for it.
    db.testing_fail_next_checkpoint();
    assert_eq!(txn.seal(Duration::from_secs(5)).unwrap(), cut);
    commit(&db, vec![put(1, A, 2), put(2, A, 2)]);
    assert_eq!(value_at(&db, 1, &cut), 1);
    assert_eq!(value_at(&db, 2, &cut), 0);
    assert_eq!(value_at(&db, 1, &db.read().cut()), 2);
    assert!(db.checkpoint().is_err(), "the seal left the failure armed");
}

#[test]
fn a_cut_answers_the_same_after_a_reopen_without_a_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = {
        let db = Database::open(dir.path()).unwrap();
        db.testing_skip_checkpoint();
        for value in 1..=5 {
            commit(&db, vec![put(1, A, value)]);
        }
        let cut = db.read().cut();
        commit(&db, vec![put(1, A, 6)]);
        cut.vector().encode()
    };
    let db = Database::open(dir.path()).unwrap();
    let vector = VersionVector::decode_from(&bytes, &mut 0).unwrap();
    assert_eq!(value_at(&db, 1, &SealedCut::from_vector(vector)), 5);
}

type Key = (u32, RevisionId);

fn key(claim: &Claim) -> Key {
    (claim.session().0, claim.revision())
}

/// Page from `from` to the end with a new stream per page, as a server
/// with no memory of its clients does. Checks every cursor on the way.
fn page_through(db: &Database, from: &VersionVector, page: usize) -> Vec<Key> {
    let every: BTreeSet<Key> = db.export_claims().iter().map(key).collect();
    let mut cursor = from.clone();
    let mut got = Vec::new();
    loop {
        let mut stream = db.subscribe(&cursor).unwrap();
        assert_eq!(
            stream.cursor(),
            cursor,
            "nothing handed out yet, or no news"
        );
        let chunk = stream.next_chunk(page);
        assert!(chunk.len() <= page);
        got.extend(chunk.iter().map(key));
        let bytes = stream.cursor().encode();
        cursor = VersionVector::decode_from(&bytes, &mut 0).unwrap();
        let handed: BTreeSet<Key> = got.iter().copied().collect();
        for (session, revision) in &every {
            let id = infinite_db::SessionId(*session);
            assert_eq!(
                cursor.admits(id, *revision),
                from.admits(id, *revision) || handed.contains(&(*session, *revision)),
                "the cursor covers exactly what was handed out"
            );
        }
        assert!(cursor.len() <= from.len() + 5, "named: {}", cursor.len());
        if stream.remaining() == 0 {
            return got;
        }
    }
}

#[test]
fn a_feed_pages_by_its_cursor_without_gaps_or_repeats() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let mut cursors = vec![VersionVector::default(), db.capture_version_vector()];
    // Two sessions stay open throughout, around many short ones.
    let long = [db.open_session().unwrap(), db.open_session().unwrap()];
    for step in 0..40u64 {
        let claims = |n: u64| {
            (0..n)
                .map(|at| put(u128::from(step * 10 + at) + 1, A, step))
                .collect()
        };
        match step % 5 {
            0 => commit_in(&db, &long[0], claims(3)),
            3 => commit_in(&db, &long[1], claims(1)),
            _ => commit(&db, claims(2)),
        }
        cursors.push(db.capture_version_vector());
    }
    let every = db.export_claims();
    for from in &cursors {
        let mut expected: Vec<Key> = every
            .iter()
            .filter(|claim| !from.admits(claim.session(), claim.revision()))
            .map(key)
            .collect();
        expected.sort_unstable();
        for page in [1, 2, 7, 1_000] {
            assert_eq!(page_through(&db, from, page), expected);
        }
    }
}

#[test]
fn a_stream_cursor_follows_later_commits() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    commit(&db, vec![put(1, A, 1), put(2, A, 1)]);
    let mut stream = db.subscribe(&VersionVector::default()).unwrap();
    assert_eq!(stream.next_chunk(10).len(), 2);
    assert_eq!(stream.cursor(), db.capture_version_vector());
    commit(&db, vec![put(3, A, 1), put(4, A, 1)]);
    // The chunk ends inside the commit; the cursor says so.
    assert_eq!(stream.next_chunk(1).len(), 1);
    assert_eq!(stream.remaining(), 1);
    let mut resumed = db.subscribe(&stream.cursor()).unwrap();
    let rest = resumed.next_chunk(10);
    assert_eq!(rest.len(), 1);
    assert_eq!(rest, stream.next_chunk(10));
    assert_eq!(resumed.cursor(), stream.cursor());
    assert_eq!(stream.cursor(), db.capture_version_vector());
}

#[test]
fn a_feed_paged_while_others_commit_misses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    let writers: Vec<_> = (0..3u128)
        .map(|writer| {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                for at in 0..60u128 {
                    let id = writer * 1_000 + at * 3 + 1;
                    commit(&db, vec![put(id, A, 1), put(id + 1, A, 1)]);
                }
            })
        })
        .collect();
    let mut cursor = VersionVector::default();
    let mut got = Vec::new();
    loop {
        let done = writers.iter().all(|writer| writer.is_finished());
        let mut stream = db.subscribe(&cursor).unwrap();
        got.extend(stream.next_chunk(5).iter().map(key));
        cursor = stream.cursor();
        if done && stream.remaining() == 0 {
            break;
        }
    }
    for writer in writers {
        writer.join().unwrap();
    }
    let count = got.len();
    let unique: BTreeSet<Key> = got.into_iter().collect();
    assert_eq!(unique.len(), count, "a claim came twice");
    assert_eq!(unique, db.export_claims().iter().map(key).collect());
}

#[test]
fn last_commit_changes_with_its_scope_only_and_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = {
        let db = Database::open(dir.path()).unwrap();
        assert_eq!(db.last_commit(A), None);
        commit(&db, vec![put(1, A, 1), put(2, A, 1)]);
        let first = db.last_commit(A).unwrap();
        assert_eq!(db.last_commit(B), None);
        assert_eq!(value_at(&db, 2, &first.cut()), 1);

        commit(&db, vec![put(3, B, 1)]);
        assert_eq!(db.last_commit(A).unwrap(), first, "B changed, not A");
        let in_b = db.last_commit(B).unwrap();
        assert_eq!(value_at(&db, 3, &in_b.cut()), 1);

        // Id 2 moves to B: A lost a member, though nothing was written in it.
        commit(&db, vec![put(2, B, 2)]);
        let moved = db.last_commit(A).unwrap();
        assert_ne!(moved, first);
        assert_eq!(db.last_commit(B).unwrap(), moved);

        // A tombstone is a change too.
        let session = db.open_session().unwrap();
        let dead = db
            .fetch_latest(NodeId::from_raw(1), ReadView::Live)
            .unwrap();
        commit_in(&db, &session, vec![dead.with_tombstone(true)]);
        assert_ne!(db.last_commit(A).unwrap(), moved);
        assert_eq!(db.last_commit(B).unwrap(), moved);
        assert_eq!(value_at(&db, 1, &first.cut()), 1, "old cuts still answer");
        (db.last_commit(A), db.last_commit(B))
    };
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(db.last_commit(A), a);
    assert_eq!(db.last_commit(B), b);
    commit(&db, vec![put(4, B, 1)]);
    assert_eq!(db.last_commit(A), a);
    assert_ne!(db.last_commit(B), b);
}

#[test]
fn last_commit_names_the_same_commit_after_crash_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let before = {
        let db = Database::open(dir.path()).unwrap();
        db.testing_skip_checkpoint();
        commit(&db, vec![put(1, A, 1)]);
        commit(&db, vec![put(2, B, 1)]);
        commit(&db, vec![put(1, B, 2)]);
        commit(&db, vec![put(9, SpaceId(3), 1)]);
        [A, B].map(|scope| db.last_commit(scope).unwrap())
    };
    // Lose the unsynced commit log; the session logs still hold it all.
    std::fs::remove_file(dir.path().join("meta").join("commits.bin")).unwrap();
    let db = Database::open(dir.path()).unwrap();
    for (scope, before) in [A, B].into_iter().zip(before) {
        let after = db.last_commit(scope).unwrap();
        assert_eq!(
            (after.session, after.revision),
            (before.session, before.revision)
        );
        assert_eq!(value_at(&db, 1, &after.cut()), 2);
    }
}

#[test]
fn an_equal_last_commit_means_an_equal_scope() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    let writers: Vec<_> = (0..4u64)
        .map(|writer| {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                let session = db.open_session().unwrap();
                for at in 0..80u64 {
                    // Ids move between the scopes, across writers.
                    let scope = if (writer + at) % 3 == 0 { B } else { A };
                    commit_in(&db, &session, vec![put(u128::from(at % 7) + 1, scope, at)]);
                }
            })
        })
        .collect();
    let mut kept = None;
    loop {
        let done = writers.iter().all(|writer| writer.is_finished());
        let now = db.last_commit(A);
        if let (Some((stamp, rows)), Some(now)) = (&kept, &now) {
            if stamp == now {
                assert_eq!(rows, &db.query_cut_scope(&now.cut(), A));
            }
        }
        kept = now.map(|now| (now.clone(), db.query_cut_scope(&now.cut(), A)));
        if done {
            break;
        }
    }
    for writer in writers {
        writer.join().unwrap();
    }
    // Settled: the last commit's cut is the scope as it stands.
    for scope in [A, B] {
        let last = db.last_commit(scope).unwrap();
        assert_eq!(
            db.query_cut_scope(&last.cut(), scope),
            db.query_cut_scope(&db.read().cut(), scope)
        );
    }
    let before = [A, B].map(|scope| db.last_commit(scope));
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!([A, B].map(|scope| db.last_commit(scope)), before);
}

#[test]
fn every_import_changes_last_commit() {
    let (from, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let source = Database::open(from.path()).unwrap();
    let target = Database::open(to.path()).unwrap();
    // One writer throughout, so both imports land in one local session.
    let session = source.open_session().unwrap();
    commit_in(&source, &session, vec![put(1, A, 1)]);
    target
        .import_batch(source.export_batch(source.export_claims()).unwrap())
        .unwrap();
    let first = target.last_commit(A).unwrap();
    commit_in(&source, &session, vec![put(2, A, 1)]);
    let batch = source.export_batch(source.export_claims()).unwrap();
    target.import_batch(batch.clone()).unwrap();
    let second = target.last_commit(A).unwrap();
    assert_ne!(second, first);
    target.import_batch(batch).unwrap();
    assert_eq!(target.last_commit(A).unwrap(), second, "nothing was new");
}
