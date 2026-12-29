//! Backups of an open database, and putting one back (D-050-95).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use infinite_db::backup::{restore, verify};
use infinite_db::catalog::CompactionPolicy;
use infinite_db::encryption::{Encryption, MasterKey};
use infinite_db::open::testing_encrypted;
use infinite_db::{
    Claim, Database, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId,
};

fn options() -> OpenOptions {
    let mut options = OpenOptions {
        shard_count: 4,
        ..OpenOptions::default()
    };
    // Small, so that seals run all the time.
    options.io.hot_segment_seal_threshold = 32;
    options
}

fn member(id: u128, text: &str) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(text.as_bytes().to_vec())
}

fn write(db: &Database, claims: impl IntoIterator<Item = Claim>) {
    let session = db.open_session().unwrap();
    for claim in claims {
        db.assert_claim(&session, claim).unwrap();
    }
    db.commit(&session).unwrap();
}

fn text(db: &Database, id: u128) -> Option<String> {
    let claim = db.fetch_latest(NodeId::from_raw(id), ReadView::Live)?;
    Some(String::from_utf8(claim.payload().to_vec()).unwrap())
}

fn files(root: &Path) -> Vec<PathBuf> {
    let (mut out, mut dirs) = (Vec::new(), vec![root.to_path_buf()]);
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

#[test]
fn a_backup_is_everything_up_to_its_moment() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let db = InfiniteDb::open_with(at("db"), options()).unwrap();
    for id in 0..300 {
        write(db.inner(), [member(id, "one")]);
    }
    for id in 0..40 {
        write(db.inner(), [member(id, "two")]);
    }
    let branch = db.fork_branch("plan b", [SpaceId(1)].into()).unwrap();
    let mut on = db.open_branch_session(branch).unwrap();
    on.assert_claim(member(5, "on the branch")).unwrap();
    on.commit().unwrap();
    let shard = db.inner().routing().leaves()[0].shard;
    db.inner().split_live(shard).unwrap();
    db.inner().capture_snapshot([SpaceId(1)].into()).unwrap();
    // Asserted and not committed: no part of any backup.
    let open = db.open_session().unwrap();
    db.assert_claim(&open, member(999, "not saved")).unwrap();

    let claims = db.inner().export_claims();
    let report = db.backup(at("backup")).unwrap();
    assert_eq!(report.damaged, []);
    write(db.inner(), [member(1000, "after")]);
    db.commit(&open).unwrap();

    let checked = verify(at("backup")).unwrap();
    assert_eq!((checked.files, checked.bytes), (report.files, report.bytes));
    restore(at("backup"), at("restored")).unwrap();
    let back = InfiniteDb::open_with(at("restored"), options()).unwrap();
    assert_eq!(back.inner().export_claims(), claims);
    assert_eq!(
        back.inner().replica_id().unwrap(),
        db.inner().replica_id().unwrap()
    );
    for claim in &claims {
        let cut = |db: &InfiniteDb| {
            let cut = db.cut_for_revision(claim.session(), claim.revision());
            cut.unwrap().vector().clone()
        };
        assert_eq!(cut(&back), cut(&db));
    }
    let view = back.branch_view(branch).unwrap();
    let on = back.fetch_latest(NodeId::from_raw(5), ReadView::Branch(&view));
    assert_eq!(on.unwrap().payload(), b"on the branch");
    assert!(back.inner().open_snapshot(1).is_ok());
    // It is a database like any other.
    write(back.inner(), [member(5, "three")]);
    assert_eq!(text(back.inner(), 5).as_deref(), Some("three"));
}

/// Writers, seals, compactions, splits and branch commits all go on while
/// backups are made. Each backup must hold a prefix of every writer's
/// commits, at least all that had returned when it began, and whole commits
/// only.
#[test]
fn backups_under_load_hold_whole_commits_and_lose_none() {
    const WRITERS: u64 = 4;
    let dir = tempfile::tempdir().unwrap();
    let at = |name: String| dir.path().join(name);
    let db = Arc::new(Database::open_with(at("db".into()), options()).unwrap());
    let branch = db.fork_branch("draft", [SpaceId(1)].into()).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let done: Arc<Vec<AtomicU64>> = Arc::new((0..=WRITERS).map(|_| AtomicU64::new(0)).collect());
    // Each commit writes four claims that land in several shards.
    let id = |writer: u64, n: u64, part: u64| {
        u128::from(writer + 1) << 64 | u128::from(n) << 8 | u128::from(part)
    };
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (db, stop, done) = (&db, &stop, &done);
            scope.spawn(move || {
                let mut session = db.open_session().unwrap();
                for n in 0.. {
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    if n % 16 == 0 {
                        session = db.open_session().unwrap();
                    }
                    for part in 0..4 {
                        db.assert_claim(&session, member(id(writer, n, part), "x"))
                            .unwrap();
                    }
                    db.commit(&session).unwrap();
                    done[writer as usize].store(n + 1, Ordering::SeqCst);
                }
            });
        }
        let (db, stop, done) = (&db, &stop, &done);
        scope.spawn(move || {
            for n in 0.. {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                db.append_branch(branch, vec![member(u128::from(n) + 1, "b")])
                    .unwrap();
                done[WRITERS as usize].store(n + 1, Ordering::SeqCst);
                if n % 40 == 20 {
                    db.compact(CompactionPolicy::KeepAll).unwrap();
                }
                if n % 100 == 50 && db.routing().len() < 8 {
                    let shard = db.routing().leaves()[0].shard;
                    db.split_live(shard).unwrap();
                }
            }
        });
        for round in 0..6 {
            std::thread::sleep(Duration::from_millis(150));
            let before: Vec<u64> = done.iter().map(|n| n.load(Ordering::SeqCst)).collect();
            let backup = at(format!("backup-{round}"));
            let report = db.backup(&backup).unwrap();
            assert_eq!(report.damaged, [], "round {round}");
            let to = at(format!("restored-{round}"));
            restore(&backup, &to).unwrap();
            let back = Database::open_with(&to, options()).unwrap();
            assert!(back.quarantined_blocks().is_empty());
            assert!(back.query_operation_errors(SpaceId(1)).is_empty());
            let ids: BTreeSet<u128> = back
                .export_claims()
                .iter()
                .map(|claim| claim.id().raw())
                .collect();
            let mut total = 0;
            for writer in 0..WRITERS {
                let whole = (0..)
                    .take_while(|n| (0..4).all(|part| ids.contains(&id(writer, *n, part))))
                    .count() as u64;
                assert!(whole >= before[writer as usize], "round {round}");
                total += whole * 4;
            }
            assert_eq!(ids.len() as u64, total, "a part of a commit");
            let on = back.branch_view(branch).unwrap().changed().count() as u64;
            assert!(on >= before[WRITERS as usize]);
        }
        stop.store(true, Ordering::SeqCst);
    });
}

/// A commit that is durable and that its shards could not take yet is only
/// in its session log.
#[test]
fn a_commit_that_waits_for_the_next_open_is_in_the_backup() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let db = Database::open_with(at("db"), options()).unwrap();
    let session = db.open_session().unwrap();
    for id in 0..8 {
        db.assert_claim(&session, member(id, "durable")).unwrap();
    }
    db.testing_fail_next_shard_hold();
    assert!(db.commit(&session).is_err());
    db.backup(at("backup")).unwrap();
    restore(at("backup"), at("restored")).unwrap();
    let back = Database::open_with(at("restored"), options()).unwrap();
    assert_eq!(text(&back, 3).as_deref(), Some("durable"));
}

#[test]
fn a_backup_under_a_durability_window_is_complete() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let windowed = || OpenOptions {
        durability_window: Some(Duration::from_secs(60)),
        ..options()
    };
    let db = Database::open_with(at("db"), windowed()).unwrap();
    for id in 0..100 {
        write(&db, [member(id, "x")]);
    }
    db.backup(at("backup")).unwrap();
    restore(at("backup"), at("restored")).unwrap();
    let back = Database::open_with(at("restored"), windowed()).unwrap();
    assert_eq!(back.export_claims(), db.export_claims());
}

#[test]
fn an_encrypted_backup_opens_with_the_same_key() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let encrypted = || OpenOptions {
        encryption: Some(Encryption::new(Arc::new(MasterKey::from_bytes([3; 32])))),
        ..options()
    };
    let db = Database::open_with(at("db"), encrypted()).unwrap();
    for id in 0..200 {
        write(&db, [member(id, "PAY-RATE")]);
    }
    db.backup(at("backup")).unwrap();
    for file in files(&at("backup")) {
        let bytes = std::fs::read(&file).unwrap();
        assert!(!bytes.windows(8).any(|part| part == b"PAY-RATE"));
    }
    verify(at("backup")).unwrap();
    restore(at("backup"), at("restored")).unwrap();
    let back = Database::open_with(at("restored"), encrypted()).unwrap();
    assert_eq!(back.export_claims(), db.export_claims());
}

#[test]
fn a_damaged_backup_is_not_restored() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let db = Database::open_with(at("db"), options()).unwrap();
    for id in 0..200 {
        write(&db, [member(id, "x")]);
    }
    db.backup(at("backup")).unwrap();
    for file in files(&at("backup")) {
        let whole = std::fs::read(&file).unwrap();
        if whole.is_empty() {
            continue;
        }
        let mut bad = whole.clone();
        bad[whole.len() / 2] ^= 1;
        std::fs::write(&file, bad).unwrap();
        assert!(verify(at("backup")).is_err(), "{}", file.display());
        assert!(restore(at("backup"), at("restored")).is_err());
        std::fs::remove_file(&file).unwrap();
        assert!(restore(at("backup"), at("restored")).is_err());
        assert!(!at("restored").exists() && !at("restored.partial").exists());
        std::fs::write(&file, whole).unwrap();
    }
    verify(at("backup")).unwrap();
}

#[test]
fn damage_in_the_database_is_reported_and_backed_up() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let db = Database::open_with(at("db"), options()).unwrap();
    for id in 0..200 {
        write(&db, [member(id, "x")]);
    }
    db.seal().unwrap();
    let block = files(&at("db"))
        .into_iter()
        .find(|path| path.extension().is_some_and(|ext| ext == "blk"))
        .unwrap();
    let mut bytes = std::fs::read(&block).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    std::fs::write(&block, bytes).unwrap();
    let report = db.backup(at("backup")).unwrap();
    assert_eq!(report.damaged.len(), 1);
    assert_eq!(report.damaged[0].0, block);
    verify(at("backup")).unwrap();
}

#[test]
fn a_backup_takes_no_place_that_is_taken() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let db = Database::open_with(at("db"), options()).unwrap();
    write(&db, [member(1, "x")]);
    assert!(db.backup(at("db").join("backup")).is_err(), "inside itself");
    db.backup(at("backup")).unwrap();
    assert!(db.backup(at("backup")).is_err(), "over another backup");
    verify(at("backup")).unwrap();
    std::fs::create_dir(at("next.partial")).unwrap();
    assert!(db.backup(at("next")).is_err());
    assert!(at("next.partial").exists());
    assert!(restore(at("backup"), at("db")).is_err(), "over a database");
    assert!(restore(at("db"), at("other")).is_err(), "not a backup");
    // After all of that commits still go on.
    write(&db, [member(2, "x")]);
}

/// The server's disk is lost. A laptop that synced after the last backup
/// still has the claims made since, and gives them back.
#[test]
fn what_a_restore_lost_comes_back_from_a_ledger_that_synced() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let sync = |from: &Database, to: &Database| {
        let batch = from.export_batch(from.export_claims()).unwrap();
        to.import_batch(batch).unwrap();
    };
    let laptop = Database::open_with(at("laptop"), options()).unwrap();
    {
        let server = Database::open_with(at("server"), options()).unwrap();
        for id in 0..50 {
            write(&server, [member(id, "old")]);
        }
        server.backup(at("backup")).unwrap();
        for id in 40..60 {
            write(&server, [member(id, "since the backup")]);
        }
        sync(&server, &laptop);
        write(&laptop, [member(0, "on the laptop")]);
    }
    restore(at("backup"), at("server-2")).unwrap();
    let server = Database::open_with(at("server-2"), options()).unwrap();
    // It mints the session numbers the lost server had used already.
    for id in 60..80 {
        write(&server, [member(id, "after the restore")]);
    }
    for _ in 0..2 {
        sync(&laptop, &server);
        sync(&server, &laptop);
    }
    for db in [&server, &laptop] {
        assert_eq!(text(db, 0).as_deref(), Some("on the laptop"));
        assert_eq!(text(db, 10).as_deref(), Some("old"));
        assert_eq!(text(db, 45).as_deref(), Some("since the backup"));
        assert_eq!(text(db, 70).as_deref(), Some("after the restore"));
        assert_eq!(db.export_claims().len(), 50 + 20 + 1 + 20);
    }
}

/// A disk snapshot taken before the first sync must know whose copy it is.
#[test]
fn a_new_database_has_its_replica_id_from_the_start() {
    let dir = tempfile::tempdir().unwrap();
    drop(Database::open_with(dir.path(), options()).unwrap());
    let id = dir.path().join("meta").join("replica_id.bin");
    assert!(id.exists(), "encrypted: {}", testing_encrypted());
}

#[test]
fn an_older_database_gets_its_replica_id_before_it_is_backed_up() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    drop(Database::open_with(at("db"), options()).unwrap());
    std::fs::remove_file(at("db").join("meta").join("replica_id.bin")).unwrap();
    let db = Database::open_with(at("db"), options()).unwrap();
    db.backup(at("backup")).unwrap();
    restore(at("backup"), at("restored")).unwrap();
    let back = Database::open_with(at("restored"), options()).unwrap();
    assert_eq!(back.replica_id().unwrap(), db.replica_id().unwrap());
}
