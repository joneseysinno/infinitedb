//! Encrypted databases (D-050-90, D-050-91): nothing on disk can be read
//! without the key, and a wrong key changes nothing.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use infinite_db::catalog::CompactionPolicy;
use infinite_db::encryption::{
    self, Encryption, KeyContext, KeyError, KeyProvider, MasterKey, RecoverySecret,
};
use infinite_db::tags::{TagId, TagSet};
use infinite_db::{
    Claim, Database, EngineError, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, RevisionId,
    SpaceId, StorageError,
};

const SECRET: &str = "SECRET-PAY-RATE";
const SECRET_KIND: &str = "secret_kind_name";
const SECRET_BRANCH: &str = "secret branch name";
const COUNT: u128 = 60;

fn master(byte: u8) -> Encryption {
    Encryption::new(Arc::new(MasterKey::from_bytes([byte; 32])))
}

fn options(encryption: Option<Encryption>) -> OpenOptions {
    let mut options = OpenOptions {
        shard_count: 2,
        encryption,
        ..OpenOptions::default()
    };
    options.io.hot_segment_seal_threshold = 16;
    options
}

fn payload(id: u128) -> Vec<u8> {
    format!("{SECRET} {id}").into_bytes()
}

fn member(id: u128) -> Claim {
    let mut tags = TagSet::new();
    tags.insert(TagId(1), id as u64 % 3);
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new(SECRET_KIND),
    )
    .with_payload(payload(id))
    .with_tags(tags)
}

fn write(db: &Database, ids: std::ops::Range<u128>) {
    for id in ids {
        let session = db.open_session().unwrap();
        db.assert_claim(&session, member(id)).unwrap();
        db.commit(&session).unwrap();
    }
}

/// How many of the first `count` claims are there. One that reads back as
/// anything but what was written fails the test.
fn present(db: &Database, count: u128) -> u128 {
    let found = (0..count).filter_map(|id| {
        let claim = db.fetch_latest(NodeId::from_raw(id), ReadView::Live)?;
        assert_eq!(claim.payload(), payload(id), "claim {id} changed");
        Some(())
    });
    found.count() as u128
}

fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if let Ok(bytes) = std::fs::read(&path) {
                // A live database may remove a file between the two.
                out.insert(path.strip_prefix(root).unwrap().to_path_buf(), bytes);
            }
        }
    }
    out
}

fn put(root: &Path, files: &BTreeMap<PathBuf, Vec<u8>>) {
    for (name, bytes) in files {
        let path = root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}

fn holds(bytes: &[u8], text: &str) -> bool {
    bytes.windows(text.len()).any(|at| at == text.as_bytes())
}

/// Files in which one of the planted texts can be read.
fn readable(files: &BTreeMap<PathBuf, Vec<u8>>) -> Vec<PathBuf> {
    let texts = [SECRET, SECRET_KIND, SECRET_BRANCH];
    let found = files
        .iter()
        .filter(|(_, bytes)| texts.iter().any(|text| holds(bytes, text)));
    found.map(|(name, _)| name.clone()).collect()
}

/// Take a database through everything that writes files, and hand its files
/// to `look` at each stage.
fn through_every_stage(encryption: Option<Encryption>, look: impl Fn(&str, &Path)) {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(encryption);
    opts.checkpoint_commits = 0;
    // The smallest, so that the indexes write their runs.
    opts.index_memory_bytes = Some(1);
    opts.block_cache_bytes = Some(1);
    opts.durability_window = Some(std::time::Duration::from_secs(3600));
    let db = InfiniteDb::open_with(dir.path(), opts.clone()).unwrap();
    look("opened", dir.path());
    let session = db.inner().open_session().unwrap();
    db.inner().assert_claim(&session, member(900)).unwrap();
    look("in the middle of a commit", dir.path());
    db.inner().commit(&session).unwrap();
    write(db.inner(), 0..10);
    look("committed and only in the logs", dir.path());
    db.inner().flush_durable().unwrap();
    db.inner().checkpoint().unwrap();
    look("checkpointed", dir.path());
    write(db.inner(), 10..COUNT);
    db.inner().wait_indexes().unwrap();
    look("sealed, with index runs", dir.path());
    let branch = db.fork_branch(SECRET_BRANCH, [SpaceId(1)].into()).unwrap();
    let mut on = db.open_branch_session(branch).unwrap();
    on.assert_claim(member(901)).unwrap();
    on.commit().unwrap();
    look("with a branch", dir.path());
    db.inner().compact(CompactionPolicy::KeepAll).unwrap();
    look("compacted", dir.path());
    let shard = db.inner().routing().leaves()[0].shard;
    db.inner().split_live(shard).unwrap();
    db.inner().capture_snapshot([SpaceId(1)].into()).unwrap();
    write(db.inner(), COUNT..COUNT + 10);
    look("split", dir.path());
    // What a killed process leaves behind opens under the same key.
    let killed = tempfile::tempdir().unwrap();
    put(killed.path(), &files(dir.path()));
    drop(session);
    drop(db);
    look("closed", dir.path());
    let again = Database::open_with(killed.path(), opts.clone()).unwrap();
    look("recovered after a kill", killed.path());
    assert!(present(&again, COUNT + 10) >= COUNT);
    let again = InfiniteDb::open_with(dir.path(), opts).unwrap();
    look("opened again", dir.path());
    assert_eq!(present(again.inner(), COUNT + 10), COUNT + 10);
    let view = again.branch_view(branch).unwrap();
    assert_eq!(view.changed().count(), 1);
}

#[test]
fn no_file_shows_what_was_stored() {
    through_every_stage(Some(master(1)), |stage, root| {
        let files = files(root);
        assert_eq!(readable(&files), [] as [PathBuf; 0], "{stage}");
        for (name, bytes) in &files {
            let open = name.starts_with("index_runs")
                || ["format_version.bin", "keys.bin", "keys.bak"]
                    .iter()
                    .any(|plain| name.ends_with(plain));
            // A file that was just created is still empty.
            assert!(
                open || bytes.is_empty() || bytes.starts_with(b"IDB_SEAL"),
                "{stage}: {} is not sealed",
                name.display()
            );
        }
    });
}

/// The same search finds the text in a plain database, so it can find it.
#[test]
fn the_search_finds_text_in_a_plain_database() {
    let kinds = std::cell::RefCell::new(std::collections::BTreeSet::new());
    through_every_stage(None, |_, root| {
        for name in readable(&files(root)) {
            let text = name.to_string_lossy().replace('\\', "/");
            let folder = text.split('/').next().unwrap().to_string();
            kinds.borrow_mut().insert(folder);
        }
    });
    let kinds: Vec<_> = kinds.into_inner().into_iter().collect();
    assert_eq!(kinds, ["branches", "sessions", "shards"]);
}

fn error(opened: Result<Database, EngineError>) -> StorageError {
    match opened {
        Err(EngineError::Storage(err)) => err,
        Err(err) => panic!("another error: {err}"),
        Ok(_) => panic!("opened"),
    }
}

struct Unreachable;

impl KeyProvider for Unreachable {
    fn wrap(&self, _: &KeyContext, _: &[u8; 32]) -> Result<Vec<u8>, KeyError> {
        Err(KeyError::Unavailable("no network".into()))
    }

    fn unwrap(&self, _: &KeyContext, _: &[u8]) -> Result<zeroize::Zeroizing<[u8; 32]>, KeyError> {
        Err(KeyError::Unavailable("no network".into()))
    }
}

/// A database whose newest claims are only in its session logs, as a kill
/// leaves it: an open has the most to recover, and so the most to lose.
fn killed(encryption: Option<Encryption>) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options(encryption)).unwrap();
    write(&db, 0..COUNT);
    let killed = tempfile::tempdir().unwrap();
    put(killed.path(), &files(dir.path()));
    killed
}

#[test]
fn an_open_without_the_right_key_changes_no_byte() {
    let dir = killed(Some(master(1)));
    let before = files(dir.path());
    let open = |encryption| error(Database::open_with(dir.path(), options(encryption)));
    assert!(matches!(open(Some(master(2))), StorageError::WrongKey));
    assert!(matches!(open(None), StorageError::KeyRequired));
    let unreachable = Encryption::new(Arc::new(Unreachable));
    assert!(matches!(
        open(Some(unreachable)),
        StorageError::KeyUnavailable(_)
    ));
    for repaired in [
        Database::repair_shard_logs(dir.path()).map(drop),
        Database::repair_commit_log(dir.path()).map(drop),
        Database::repair_shard_logs_with(dir.path(), Some(&master(2))).map(drop),
        Database::repair_commit_log_with(dir.path(), Some(&master(2))).map(drop),
        infinite_db::reshard::split_shard(dir.path(), options(Some(master(2))), 0).map(drop),
    ] {
        assert!(repaired.is_err());
    }
    // The functions that take a bare path do not read or write either.
    assert!(infinite_db::commit_log::load(dir.path()).is_err());
    assert!(infinite_db::commit_log::rewrite(dir.path(), &[]).is_err());
    assert!(infinite_db::checkpoint::load(dir.path()).is_err());
    let counters = infinite_db::persisted_counters::PersistedCounters::fresh();
    assert!(infinite_db::persisted_counters::save_counters(dir.path(), &counters).is_err());
    assert_eq!(files(dir.path()), before);
    let db = Database::open_with(dir.path(), options(Some(master(1)))).unwrap();
    assert_eq!(present(&db, COUNT), COUNT);
}

#[test]
fn a_damaged_key_file_is_replaced_by_its_copy_or_reported() {
    let good = killed(Some(master(1)));
    let good = files(good.path());
    let (main, copy) = (Path::new("meta/keys.bin"), Path::new("meta/keys.bak"));
    let bytes = good[main].clone();
    assert_eq!(good[copy], bytes);
    let damage = |names: &[&Path], bytes: Option<Vec<u8>>| {
        let dir = tempfile::tempdir().unwrap();
        put(dir.path(), &good);
        for name in names {
            match &bytes {
                Some(bytes) => std::fs::write(dir.path().join(name), bytes).unwrap(),
                None => std::fs::remove_file(dir.path().join(name)).unwrap(),
            }
        }
        dir
    };
    let open = |dir: &tempfile::TempDir| Database::open_with(dir.path(), options(Some(master(1))));
    let flipped = |at: usize| {
        let mut bad = bytes.clone();
        bad[at] ^= 1;
        Some(bad)
    };
    for changed in [flipped(0), flipped(100), Some(Vec::new()), None] {
        for name in [main, copy] {
            let dir = damage(&[name], changed.clone());
            drop(open(&dir).unwrap());
            let after = files(dir.path());
            assert_eq!((&after[main], &after[copy]), (&bytes, &bytes));
        }
        let dir = damage(&[main, copy], changed);
        let before = files(dir.path());
        assert!(matches!(error(open(&dir)), StorageError::KeysDamaged(_)));
        assert_eq!(files(dir.path()), before);
    }
    // Someone puts in a recovery key of their own and mends the checksum.
    let mut forged = bytes.clone();
    forged[26..59].fill(1);
    let end = forged.len() - 32;
    let sum = blake3::hash(&forged[..end]);
    forged[end..].copy_from_slice(sum.as_bytes());
    let dir = damage(&[main, copy], Some(forged));
    let before = files(dir.path());
    assert!(matches!(error(open(&dir)), StorageError::KeysDamaged(_)));
    assert_eq!(files(dir.path()), before);
}

#[test]
fn a_creation_cut_short_is_carried_on() {
    let dir = tempfile::tempdir().unwrap();
    drop(Database::open_with(dir.path(), options(Some(master(1)))).unwrap());
    let all = files(dir.path());
    // Only the keys got written, before the format.
    let keys: BTreeMap<_, _> = all
        .iter()
        .filter(|(name, _)| name.to_string_lossy().contains("keys."))
        .map(|(name, bytes)| (name.clone(), bytes.clone()))
        .collect();
    assert_eq!(keys.len(), 2);
    for with in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        put(dir.path(), &keys);
        let refused = error(Database::open_with(dir.path(), options(None)));
        assert!(matches!(refused, StorageError::KeyRequired));
        // Nothing is stored yet, so another key may start over.
        let db = Database::open_with(dir.path(), options(Some(master(with)))).unwrap();
        write(&db, 0..3);
        drop(db);
        let db = Database::open_with(dir.path(), options(Some(master(with)))).unwrap();
        assert_eq!(present(&db, 3), 3);
    }
    // With data there, a lost format marker does not let another key in.
    let killed = killed(Some(master(1)));
    std::fs::remove_file(killed.path().join("meta/format_version.bin")).unwrap();
    let before = files(killed.path());
    let refused = error(Database::open_with(killed.path(), options(Some(master(2)))));
    assert!(matches!(refused, StorageError::WrongKey));
    assert_eq!(files(killed.path()), before);
    let db = Database::open_with(killed.path(), options(Some(master(1)))).unwrap();
    assert_eq!(present(&db, COUNT), COUNT);
}

#[test]
fn a_plain_database_is_not_encrypted_in_place() {
    let dir = killed(None);
    let before = files(dir.path());
    let refused = error(Database::open_with(dir.path(), options(Some(master(1)))));
    assert!(matches!(refused, StorageError::NotEncrypted));
    std::fs::remove_file(dir.path().join("meta/format_version.bin")).unwrap();
    let refused = error(Database::open_with(dir.path(), options(Some(master(1)))));
    assert!(matches!(refused, StorageError::NotEncrypted));
    put(dir.path(), &before);
    assert_eq!(files(dir.path()), before);
}

#[test]
fn keys_change_and_a_lost_one_is_recovered() {
    let secret = RecoverySecret::generate().unwrap();
    let first = master(1).with_recovery(secret.public());
    let dir = killed(Some(first));
    let root = dir.path();
    let key = |byte| MasterKey::from_bytes([byte; 32]);
    let count_with = |byte| {
        let db = Database::open_with(root, options(Some(master(byte)))).unwrap();
        present(&db, COUNT)
    };
    let refused = |byte| {
        matches!(
            error(Database::open_with(root, options(Some(master(byte))))),
            StorageError::WrongKey
        )
    };
    assert!(encryption::change_master_key(root, &key(9), &key(2)).is_err());
    let before = files(root);
    encryption::change_master_key(root, &key(1), &key(2)).unwrap();
    let changed: Vec<_> = files(root)
        .into_iter()
        .filter(|(name, bytes)| before.get(name) != Some(bytes))
        .map(|(name, _)| name)
        .collect();
    assert_eq!(
        changed,
        [Path::new("meta/keys.bak"), Path::new("meta/keys.bin")]
    );
    assert!(refused(1));
    assert_eq!(count_with(2), COUNT);

    assert_eq!(encryption::add_data_key(root, &key(2)).unwrap(), 2);
    let db = Database::open_with(root, options(Some(master(2)))).unwrap();
    assert_eq!(present(&db, COUNT), COUNT);
    db.compact(CompactionPolicy::KeepAll).unwrap();
    drop(db);
    let blocks: Vec<_> = files(root)
        .into_iter()
        .filter(|(name, _)| name.extension().is_some_and(|ext| ext == "blk"))
        .collect();
    assert!(!blocks.is_empty());
    for (name, bytes) in blocks {
        assert_eq!(bytes[12..16], [2, 0, 0, 0], "{}", name.display());
    }
    assert_eq!(count_with(2), COUNT);

    // The master key is lost.
    let stranger = RecoverySecret::generate().unwrap();
    assert!(matches!(
        encryption::recover_master_key(root, &stranger, &key(3)),
        Err(StorageError::WrongKey)
    ));
    encryption::recover_master_key(root, &secret, &key(3)).unwrap();
    assert!(refused(2));
    assert_eq!(count_with(3), COUNT);

    encryption::set_recovery_key(root, &key(3), None).unwrap();
    assert!(encryption::recover_master_key(root, &secret, &key(4)).is_err());
    assert_eq!(count_with(3), COUNT);
}

/// One changed byte anywhere is an error, is reported, or is made good from
/// a second copy. It is never read as data and nothing goes missing quietly.
#[test]
fn one_changed_byte_never_goes_unnoticed() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_with(dir.path(), options(Some(master(1)))).unwrap();
    write(&db, 0..COUNT);
    db.capture_snapshot([SpaceId(1)].into()).unwrap();
    let live = files(dir.path());
    drop(db);
    let closed = files(dir.path());
    let mut cases = Vec::new();
    for state in [&live, &closed] {
        for (name, bytes) in state {
            // Index runs are thrown away by an open.
            if name.starts_with("index_runs") || bytes.is_empty() {
                continue;
            }
            // The start of each file and places spread over it.
            let step = (bytes.len() / 8).max(1);
            let places = [0, 9, 14, 20]
                .into_iter()
                .chain((48..bytes.len()).step_by(step));
            for at in places.filter(|at| *at < bytes.len()) {
                cases.push((state, name, at));
            }
        }
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let missed = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while let Some((state, name, at)) =
                    cases.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
                {
                    let work = tempfile::tempdir().unwrap();
                    put(work.path(), state);
                    let mut bytes = state[*name].clone();
                    bytes[*at] ^= 1 << (at % 8);
                    std::fs::write(work.path().join(name), bytes).unwrap();
                    // With catalogues, damage in a block is found when it is
                    // read, not at the open: see saved_catalogue.rs.
                    let options = OpenOptions {
                        saved_catalogue: false,
                        ..options(Some(master(1)))
                    };
                    let Ok(db) = Database::open_with(work.path(), options) else {
                        continue;
                    };
                    let reported = !db.quarantined_blocks().is_empty()
                        || !db.quarantined_session_wals().is_empty()
                        || !db.torn_session_wals().is_empty();
                    if present(&db, COUNT) < COUNT && !reported {
                        missed
                            .lock()
                            .unwrap()
                            .push(format!("{} at {at}", name.display()));
                    }
                }
            });
        }
    });
    assert!(cases.len() > 200, "{}", cases.len());
    assert_eq!(missed.into_inner().unwrap(), [] as [String; 0]);
}

/// Files do not open in each other's place, nor in another database.
#[test]
fn files_cannot_be_exchanged() {
    let dir = killed(Some(master(1)));
    let good = files(dir.path());
    let other = files(killed(Some(master(1))).path());
    let log = |shard: u16| PathBuf::from(format!("shards/{shard}.log"));
    for taken in [good[&log(1)].clone(), other[&log(0)].clone()] {
        let work = tempfile::tempdir().unwrap();
        put(work.path(), &good);
        std::fs::write(work.path().join(log(0)), taken).unwrap();
        let opened = Database::open_with(work.path(), options(Some(master(1))));
        // Either refused, or cut and made good from the session logs.
        if let Ok(db) = opened {
            assert_eq!(present(&db, COUNT), COUNT);
        }
    }
}
