//! Ledgers written by every published version open here, keep their claims,
//! and answer for the past (D-050-67, SES feedback F-17).

use std::path::Path;
use std::time::Duration;

use infinite_db::commit_log;
use infinite_db::{Claim, CommitSpan, EngineError, InfiniteDb, NodeId, ReadView};

const VERSIONS: [&str; 5] = ["0.5.0", "0.5.1", "0.6.0", "0.6.1", "0.7.0"];
const COMMITS: u8 = 12;

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn ledger(version: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ledgers");
    copy_dir(&fixtures.join(version), dir.path());
    dir
}

fn hub() -> NodeId {
    NodeId::from_raw(1)
}

/// The commit that wrote hub payload `n` shows exactly commits 0 to `n`.
fn assert_cut(db: &InfiniteDb, revision: &Claim) {
    let n = revision.payload()[0];
    let cut = db
        .cut_for_revision(revision.session(), revision.revision())
        .unwrap();
    let view = ReadView::Sealed(&cut);
    assert_eq!(db.fetch_latest(hub(), view).unwrap().payload(), [n]);
    for other in 0..COMMITS {
        let id = NodeId::from_raw(100 + u128::from(other));
        assert_eq!(
            db.fetch_latest(id, view).is_some(),
            other <= n,
            "commit {other} seen from commit {n}"
        );
    }
}

#[test]
fn every_published_version_opens_with_all_its_claims() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    for version in VERSIONS {
        let dir = ledger(version);
        for _ in 0..2 {
            let db = InfiniteDb::open(dir.path()).unwrap();
            let history = db.history(hub(), ReadView::Live);
            let payloads: Vec<u8> = history.iter().map(|claim| claim.payload()[0]).collect();
            assert_eq!(payloads, (0..COMMITS).collect::<Vec<_>>(), "{version}");
        }
    }
}

#[test]
fn every_published_version_can_take_checksums() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    for version in VERSIONS {
        let dir = ledger(version);
        let read = |log_checksums| {
            let options = infinite_db::OpenOptions {
                log_checksums,
                ..Default::default()
            };
            let db = InfiniteDb::open_with(dir.path(), options).unwrap();
            db.inner().export_claims()
        };
        let before = read(None);
        assert_eq!(read(Some(true)), before, "{version}");
        assert_eq!(read(None), before, "{version}, opened again");
    }
}

#[test]
fn versions_with_a_commit_log_answer_for_every_commit() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    for version in ["0.5.1", "0.6.0", "0.6.1", "0.7.0"] {
        let dir = ledger(version);
        let db = InfiniteDb::open(dir.path()).unwrap();
        assert!(db.inner().unrecorded_claims().unwrap().is_empty());
        for revision in db.history(hub(), ReadView::Live) {
            assert_cut(&db, &revision);
        }
    }
}

#[test]
fn commits_from_before_the_log_are_recorded_once_and_then_exact() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = ledger("0.5.0");
    let db = InfiniteDb::open(dir.path()).unwrap();
    let history = db.history(hub(), ReadView::Live);
    let (old, new) = history.split_at(9);
    for revision in old {
        assert!(matches!(
            db.cut_for_revision(revision.session(), revision.revision()),
            Err(EngineError::CommitNotRecorded { .. })
        ));
    }
    // The last run came back from its session log. Its cuts hold the runs
    // before it, which have no records.
    for revision in new {
        assert_cut(&db, revision);
    }
    assert_eq!(db.inner().unrecorded_claims().unwrap().len(), 18);

    let spans = db
        .inner()
        .guess_commit_spans(Duration::from_millis(750))
        .unwrap();
    assert_eq!(spans.len(), 9, "node 1 starts each commit");
    // One left out, or one that overlaps, is refused and nothing changes.
    assert!(db.inner().record_past_commits(spans[1..].to_vec()).is_err());
    let twice = [&spans[..], &spans[..1]].concat();
    assert!(db.inner().record_past_commits(twice).is_err());
    assert_eq!(db.inner().unrecorded_claims().unwrap().len(), 18);

    db.inner().record_past_commits(spans.clone()).unwrap();
    let session = db.open_session().unwrap();
    db.assert_claim(&session, history[0].clone()).unwrap();
    db.commit(&session).unwrap();
    drop(session);
    let check = |db: &InfiniteDb| {
        for revision in &history {
            assert_cut(db, revision);
        }
        assert!(db.inner().unrecorded_claims().unwrap().is_empty());
        assert_eq!(db.inner().reconstructed_commits().unwrap(), spans);
    };
    check(&db);
    drop(db);
    check(&InfiniteDb::open(dir.path()).unwrap());
}

/// 0.6.0 and 0.6.1 rebuilt the last run's records without the runs before
/// it. Recording the past mends those cuts too.
#[test]
fn a_log_rebuilt_without_the_past_gains_it() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = ledger("0.5.0");
    drop(InfiniteDb::open(dir.path()).unwrap());
    let mut records = commit_log::load(dir.path()).unwrap();
    for record in &mut records {
        let own = record.vector.get(record.session).unwrap();
        record.vector = infinite_db::VersionVector::new();
        record.vector.insert(record.session, own);
    }
    commit_log::rewrite(dir.path(), &records).unwrap();
    std::fs::remove_file(dir.path().join("meta/checkpoint.bin")).unwrap();

    let db = InfiniteDb::open(dir.path()).unwrap();
    let spans: Vec<CommitSpan> = db
        .inner()
        .guess_commit_spans(Duration::from_millis(750))
        .unwrap();
    db.inner().record_past_commits(spans).unwrap();
    for revision in db.history(hub(), ReadView::Live) {
        assert_cut(&db, &revision);
    }
}

#[test]
fn a_missing_commit_log_is_refused_until_it_is_repaired() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = ledger("0.6.1");
    drop(InfiniteDb::open(dir.path()).unwrap());
    let log = dir.path().join("meta/commits.bin");
    let kept = std::fs::read(&log).unwrap();
    std::fs::remove_file(&log).unwrap();
    let Err(err) = InfiniteDb::open(dir.path()) else {
        panic!("opened without its commit log");
    };
    assert!(err.to_string().contains("commits.bin is missing"), "{err}");

    // Putting the file back is enough.
    std::fs::write(&log, kept).unwrap();
    drop(InfiniteDb::open(dir.path()).unwrap());

    std::fs::remove_file(&log).unwrap();
    assert_eq!(
        infinite_db::Database::repair_commit_log(dir.path()).unwrap(),
        0
    );
    let db = InfiniteDb::open(dir.path()).unwrap();
    assert_eq!(db.history(hub(), ReadView::Live).len(), 12);
    assert_eq!(db.inner().unrecorded_claims().unwrap().len(), 24);
}
