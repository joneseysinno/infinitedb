//! Commits listed one by one, with exactly their own claims (D-050-101).

use infinite_db::{Claim, CommitNote, CommitSpan, InfiniteDb, Kind, NodeId, OpenOptions};
use infinite_db::{RevisionId, SpaceId};

fn note(id: u128, text: &str) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("note"),
    )
    .with_payload(text.into())
}

fn texts(db: &InfiniteDb, commit: &CommitSpan) -> Vec<String> {
    let claims = db.inner().commit_claims(commit).unwrap();
    claims
        .iter()
        .map(|claim| String::from_utf8(claim.payload().to_vec()).unwrap())
        .collect()
}

fn all(db: &InfiniteDb) -> Vec<Vec<String>> {
    let commits = db.inner().commits_from(0).unwrap();
    commits.iter().map(|commit| texts(db, commit)).collect()
}

#[test]
fn each_commit_has_its_own_claims_also_from_sealed_blocks() {
    for catalogue in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let options = || {
            let mut options = OpenOptions::default();
            options.io.hot_segment_seal_threshold = 8;
            options.saved_catalogue = catalogue;
            options
        };
        let db = InfiniteDb::open_with(dir.path(), options()).unwrap();
        let (one, two) = (db.open_session().unwrap(), db.open_session().unwrap());
        let mut expected = Vec::new();
        for round in 0..120u32 {
            let session = if round % 3 == 0 { &two } else { &one };
            let words: Vec<String> = (0..round % 4 + 1).map(|n| format!("{round}.{n}")).collect();
            let claims = words.iter().zip(1..).map(|(word, id)| note(id, word));
            db.assert_claims(session, claims.collect()).unwrap();
            if round % 2 == 0 {
                db.commit(session).unwrap();
                expected.push(words);
            } else {
                db.commit_with(session, &CommitNote::new("who")).unwrap();
                expected.push([words, vec!["who".into()]].concat());
            }
        }
        assert_eq!(all(&db), expected);
        assert_eq!(db.inner().commits_from(118).unwrap().len(), 2);
        assert_eq!(db.inner().commits_from(120).unwrap(), []);
        drop((one, two));
        drop(db);
        let db = InfiniteDb::open_with(dir.path(), options()).unwrap();
        assert_eq!(all(&db), expected);
    }
}

#[test]
fn an_imported_commit_is_one_commit() {
    let (here, there) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let from = InfiniteDb::open(here.path()).unwrap();
    let to = InfiniteDb::open(there.path()).unwrap();
    let session = from.open_session().unwrap();
    for text in ["first", "second", "third"] {
        from.assert_claims(&session, vec![note(1, text), note(2, text)])
            .unwrap();
        from.commit(&session).unwrap();
    }
    for commit in from.inner().commits_from(0).unwrap() {
        let claims = from.inner().commit_claims(&commit).unwrap();
        let batch = from.inner().export_batch(claims).unwrap();
        to.inner().import_batch(batch.clone()).unwrap();
        to.inner().import_batch(batch).unwrap();
    }
    assert_eq!(all(&to), all(&from));
}
