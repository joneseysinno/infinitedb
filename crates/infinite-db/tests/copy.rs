//! Copying a database to encrypt it, to change its keys, or to take the
//! encryption away (D-050-92).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use infinite_db::branch::BranchId;
use infinite_db::copy::copy_database;
use infinite_db::encryption::{Encryption, MasterKey, change_master_key};
use infinite_db::{
    Claim, Database, EngineError, InfiniteDb, Kind, NodeId, OpenOptions, RevisionId, SpaceId,
    StorageError,
};

const SECRET: &str = "SECRET-PAY-RATE";
const COUNT: u128 = 60;

fn key(byte: u8) -> Encryption {
    Encryption::new(Arc::new(MasterKey::from_bytes([byte; 32])))
}

fn options(encryption: Option<&Encryption>) -> OpenOptions {
    let mut options = OpenOptions {
        shard_count: 2,
        encryption: encryption.cloned(),
        ..OpenOptions::default()
    };
    options.io.hot_segment_seal_threshold = 16;
    options
}

fn member(id: u128) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(format!("{SECRET} {id}").into_bytes())
}

fn write(db: &Database, ids: std::ops::Range<u128>) {
    for id in ids {
        let session = db.open_session().unwrap();
        db.assert_claim(&session, member(id)).unwrap();
        db.commit(&session).unwrap();
    }
}

/// A database with every kind of file: sealed blocks, tails, a split shard,
/// deletions, a snapshot, and a branch with commits. Returns the branch.
fn build(root: &Path, encryption: Option<&Encryption>) -> BranchId {
    let db = InfiniteDb::open_with(root, options(encryption)).unwrap();
    write(db.inner(), 0..COUNT);
    let branch = db.fork_branch("a branch", [SpaceId(1)].into()).unwrap();
    for id in [5, 901, 902] {
        let mut on = db.open_branch_session(branch).unwrap();
        on.assert_claim(member(id)).unwrap();
        on.commit().unwrap();
    }
    let shard = db.inner().routing().leaves()[0].shard;
    db.inner().split_live(shard).unwrap();
    db.inner().capture_snapshot([SpaceId(1)].into()).unwrap();
    // Second revisions, and a few claims that stay in the tails.
    write(db.inner(), 0..7);
    branch
}

fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let name = path.strip_prefix(root).unwrap().to_path_buf();
                out.insert(name, std::fs::read(&path).unwrap());
            }
        }
    }
    out
}

fn readable(root: &Path) -> Vec<PathBuf> {
    let has = |bytes: &[u8]| {
        bytes
            .windows(SECRET.len())
            .any(|part| part == SECRET.as_bytes())
    };
    let found = files(root).into_iter().filter(|(_, bytes)| has(bytes));
    found.map(|(name, _)| name).collect()
}

/// All that a reader can see: every revision, what a past commit saw, and
/// the branch.
fn seen(
    root: &Path,
    encryption: Option<&Encryption>,
    branch: BranchId,
) -> impl PartialEq + std::fmt::Debug + use<> {
    let db = InfiniteDb::open_with(root, options(encryption)).unwrap();
    let claims = db.inner().export_claims();
    let cuts: Vec<_> = claims
        .iter()
        .map(|claim| {
            db.inner()
                .cut_for_revision(claim.session(), claim.revision())
                .unwrap()
                .vector()
                .clone()
        })
        .collect();
    let view = db.branch_view(branch).unwrap();
    let on: Vec<_> = view
        .changed()
        .map(|id| view.revisions(id).to_vec())
        .collect();
    let names: Vec<_> = db.inner().branches();
    (claims, cuts, on, names)
}

#[test]
fn a_copy_holds_the_same_under_another_key_or_none() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let (first, second) = (key(1), key(2));
    let branch = build(&at("plain"), None);
    let before = seen(&at("plain"), None, branch);
    assert!(!readable(&at("plain")).is_empty());

    let report = copy_database(at("plain"), None, at("one"), Some(&first)).unwrap();
    assert_eq!(report.revisions, COUNT as usize + 7);
    assert_eq!(report.commits, COUNT as usize + 7);
    assert_eq!(report.branches, 2);
    assert_eq!(report.left_out, []);
    copy_database(at("one"), Some(&first), at("two"), Some(&second)).unwrap();
    copy_database(at("two"), Some(&second), at("back"), None).unwrap();

    assert_eq!(readable(&at("one")), Vec::<PathBuf>::new());
    assert_eq!(readable(&at("two")), Vec::<PathBuf>::new());
    assert!(seen(&at("one"), Some(&first), branch) == before);
    assert!(seen(&at("two"), Some(&second), branch) == before);
    assert!(seen(&at("back"), None, branch) == before);
    assert!(seen(&at("plain"), None, branch) == before, "the source");
    // A data key of its own: the first master key opens nothing of it.
    let opened = Database::open_with(at("two"), options(Some(&first)));
    assert!(matches!(
        opened.err(),
        Some(EngineError::Storage(StorageError::WrongKey))
    ));
    let mut left: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    assert_eq!(left, ["back", "one", "plain", "two"]);
}

#[test]
fn a_copy_can_be_written_on() {
    let dir = tempfile::tempdir().unwrap();
    let (from, to) = (dir.path().join("a"), dir.path().join("b"));
    let (first, second) = (key(1), key(2));
    build(&from, None);
    copy_database(&from, None, &to, Some(&first)).unwrap();
    for round in 0..3 {
        let db = Database::open_with(&to, options(Some(&first))).unwrap();
        write(&db, 1000 + round * 40..1040 + round * 40);
    }
    change_master_key(
        &to,
        &MasterKey::from_bytes([1; 32]),
        &MasterKey::from_bytes([2; 32]),
    )
    .unwrap();
    let db = Database::open_with(&to, options(Some(&second))).unwrap();
    assert_eq!(db.export_claims().len(), COUNT as usize + 7 + 120);
    drop(db);
    assert_eq!(readable(&to), Vec::<PathBuf>::new());
}

#[test]
fn what_a_kill_left_is_copied_too() {
    let dir = tempfile::tempdir().unwrap();
    let (live, killed, to) = (
        dir.path().join("a"),
        dir.path().join("b"),
        dir.path().join("c"),
    );
    let db = Database::open_with(&live, options(None)).unwrap();
    write(&db, 0..10);
    for (name, bytes) in files(&live) {
        let path = killed.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    let report = copy_database(&killed, None, &to, Some(&key(1))).unwrap();
    assert_eq!((report.revisions, report.commits), (10, 10));
    let copy = Database::open_with(&to, options(Some(&key(1)))).unwrap();
    assert_eq!(copy.export_claims(), db.export_claims());
}

#[test]
fn a_torn_branch_log_is_copied_up_to_its_end_and_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (from, to) = (dir.path().join("a"), dir.path().join("b"));
    let branch = build(&from, None);
    let log = from.join("branches").join(format!("{}.ovl", branch.0));
    let bytes = std::fs::read(&log).unwrap();
    std::fs::write(&log, &bytes[..bytes.len() - 3]).unwrap();
    let report = copy_database(&from, None, &to, Some(&key(1))).unwrap();
    assert_eq!(report.left_out.len(), 1);
    assert_eq!(report.left_out[0].0, log);
    assert_eq!(std::fs::read(&log).unwrap().len(), bytes.len() - 3);
    let db = InfiniteDb::open_with(&to, options(Some(&key(1)))).unwrap();
    assert_eq!(db.branch_view(branch).unwrap().changed().count(), 2);
}

/// The error, once it is clear that no copy or part of one was left.
fn refused(from: &Path, with: Option<&Encryption>, to: &Path) -> String {
    let err = copy_database(from, with, to, Some(&key(9))).unwrap_err();
    assert!(!to.exists(), "{err}");
    assert!(!to.with_file_name("to.partial").exists(), "{err}");
    err.to_string()
}

#[test]
fn a_copy_that_would_lose_something_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let to = dir.path().join("to");
    let from = dir.path().join("from");
    let expect = |why: String, part: &str| assert!(why.contains(part), "{why}");

    expect(refused(&from, None, &to), "is not a database");
    build(&from, Some(&key(1)));
    expect(refused(&from, None, &to), "encrypted");
    let before = files(&from);
    expect(refused(&from, Some(&key(2)), &to), "does not open");
    assert!(files(&from) == before);
    expect(
        refused(&from, Some(&key(1)), &from.join("to")),
        "into itself",
    );

    std::fs::write(from.join("meta").join("future.bin"), b"?").unwrap();
    expect(refused(&from, Some(&key(1)), &to), "future.bin");
    std::fs::remove_file(from.join("meta").join("future.bin")).unwrap();

    let block = files(&from)
        .into_keys()
        .find(|name| name.extension().is_some_and(|ext| ext == "blk"))
        .unwrap();
    let whole = std::fs::read(from.join(&block)).unwrap();
    let mut bad = whole.clone();
    bad[whole.len() / 2] ^= 1;
    std::fs::write(from.join(&block), bad).unwrap();
    expect(refused(&from, Some(&key(1)), &to), "cannot be read");
    std::fs::write(from.join(&block), whole).unwrap();

    std::fs::create_dir(&to).unwrap();
    copy_database(&from, Some(&key(1)), &to, None).unwrap();
    let err = copy_database(&from, Some(&key(1)), &to, None).unwrap_err();
    expect(err.to_string(), "is not empty");
    let partial = dir.path().join("next.partial");
    std::fs::create_dir(&partial).unwrap();
    let err = copy_database(&from, Some(&key(1)), dir.path().join("next"), None).unwrap_err();
    expect(err.to_string(), "delete it first");
    assert!(partial.exists());
}

/// Databases as earlier releases wrote them, with blocks, logs and records
/// in the older formats.
#[test]
fn ledgers_of_earlier_releases_are_copied() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ledgers");
    let mut versions = 0;
    for version in std::fs::read_dir(fixtures).unwrap() {
        let version = version.unwrap().path();
        if !version.is_dir() {
            continue;
        }
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("a"), dir.path().join("b"));
        for (name, bytes) in files(&version) {
            let path = from.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, bytes).unwrap();
        }
        let report = copy_database(&from, None, &to, Some(&key(1))).unwrap();
        assert!(report.revisions > 0, "{}", version.display());
        let claims = |root: &Path, encryption: Option<&Encryption>| {
            let options = OpenOptions {
                encryption: encryption.cloned(),
                ..OpenOptions::default()
            };
            Database::open_with(root, options).unwrap().export_claims()
        };
        assert_eq!(claims(&to, Some(&key(1))), claims(&from, None));
        versions += 1;
    }
    assert!(versions > 0);
}
