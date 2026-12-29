//! One owner for each database folder (D-050-94).

use std::path::Path;
use std::process::{Command, Stdio};

use infinite_db::{
    Claim, Database, EngineError, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId,
    StorageError,
};

const CHILD: &str = "INFINITE_DB_LOCK_TEST_CHILD";

fn write(db: &Database, id: u128) {
    let session = db.open_session().unwrap();
    let claim = Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("note"),
    );
    db.assert_claim(&session, claim).unwrap();
    db.commit(&session).unwrap();
}

fn in_use<T>(result: Result<T, EngineError>) -> bool {
    matches!(result, Err(EngineError::Storage(StorageError::InUse(_))))
}

#[test]
fn a_folder_has_one_owner_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = Database::open(path).unwrap();
    write(&db, 1);
    assert!(in_use(Database::open(path)));
    assert!(in_use(Database::repair_shard_logs(path)));
    assert!(in_use(Database::repair_branch_logs(path)));
    assert!(in_use(Database::repair_commit_log(path)));
    assert!(in_use(Database::split_shard(
        path,
        OpenOptions::default(),
        0
    )));
    let copy = dir.path().with_extension("copy");
    assert!(in_use(infinite_db::copy::copy_database(
        path, None, &copy, None
    )));
    // Refusing the others did it no harm.
    write(&db, 2);
    drop(db);
    let db = Database::open(path).unwrap();
    for id in [1, 2] {
        let found = db.fetch_latest(NodeId::from_raw(id), ReadView::Live);
        assert!(found.is_some(), "{id}");
    }
}

#[test]
fn closing_frees_the_folder_at_once() {
    let dir = tempfile::tempdir().unwrap();
    for id in 0..30 {
        write(&Database::open(dir.path()).unwrap(), id);
    }
}

/// Not a test by itself: the process the next one kills.
#[test]
fn child_holds_the_folder() {
    let Some(path) = std::env::var_os(CHILD) else {
        return;
    };
    let db = Database::open(Path::new(&path)).unwrap();
    write(&db, 7);
    std::fs::write(Path::new(&path).with_extension("ready"), b"").unwrap();
    loop {
        std::thread::park();
    }
}

#[test]
fn another_process_is_kept_out_until_it_dies() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["child_holds_the_folder", "--exact", "--test-threads=1"])
        .env(CHILD, &path)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    while !path.with_extension("ready").exists() {
        assert!(child.try_wait().unwrap().is_none(), "the child failed");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(in_use(Database::open(&path)));
    child.kill().unwrap();
    child.wait().unwrap();
    // Nothing to clean up, and what it committed is there.
    let db = Database::open(&path).unwrap();
    assert!(
        db.fetch_latest(NodeId::from_raw(7), ReadView::Live)
            .is_some()
    );
}
