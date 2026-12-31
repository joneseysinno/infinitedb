//! One server with a database for each company or project, all in one
//! process with one memory budget: nothing of one may turn up in another,
//! in an answer or in a file.

use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use infinite_db::{
    Claim, EngineRuntime, InfiniteDb, Kind, NodeId, OpenOptions, ReadView, RevisionId,
    RuntimeOptions, SpaceId,
};

const COMPANIES: usize = 8;
const IDS: u128 = 60;

fn mark(company: usize) -> String {
    format!("<<property of company {company:03}>>")
}

/// All companies use the same ids, kinds and scope.
fn record(company: usize, id: u128, turn: usize) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("record"),
    )
    .with_payload(format!("{} turn {turn}", mark(company)).into_bytes())
}

fn files(at: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(at).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files(&path, out);
        } else {
            out.push(path);
        }
    }
}

/// Which companies' marks are in the files under `at`.
fn marks_in(at: &Path) -> Vec<usize> {
    let mut all = Vec::new();
    files(at, &mut all);
    let bytes: Vec<Vec<u8>> = all
        .iter()
        .map(|path| std::fs::read(path).unwrap())
        .collect();
    (0..COMPANIES)
        .filter(|company| {
            let mark = mark(*company).into_bytes();
            bytes
                .iter()
                .any(|bytes| bytes.windows(mark.len()).any(|window| window == mark))
        })
        .collect()
}

fn only_own(db: &InfiniteDb, company: usize) {
    let own = mark(company).into_bytes();
    let check = |claim: &Claim| {
        assert!(
            claim.payload().starts_with(&own),
            "company {company} reads {}",
            String::from_utf8_lossy(claim.payload())
        );
    };
    let cut = db.seal(Duration::from_secs(20)).unwrap();
    for id in (0..IDS).map(NodeId::from_raw) {
        db.fetch(id, ReadView::Live).iter().for_each(check);
        db.fetch(id, ReadView::Sealed(&cut)).iter().for_each(check);
    }
    db.inner().query(SpaceId(1)).iter().for_each(check);
}

#[test]
fn databases_in_one_process_share_memory_and_nothing_else() {
    let root = tempfile::tempdir().unwrap();
    let runtime = EngineRuntime::new(RuntimeOptions {
        // Far too little, so pages of all of them push each other out.
        block_cache_bytes: Some(48 << 10),
        ..Default::default()
    })
    .unwrap();
    let options = || {
        let mut options = OpenOptions {
            runtime: Some(runtime.clone()),
            // So that the marks can be found in the files.
            block_compression: Some(false),
            log_checksums: Some(true),
            checkpoint_commits: 5,
            ..Default::default()
        };
        options.io.hot_segment_seal_threshold = 20;
        options
    };
    let folder = |company: usize| root.path().join(format!("company-{company}"));
    let backup = |company: usize| root.path().join(format!("backup-{company}"));
    thread::scope(|scope| {
        for company in 0..COMPANIES {
            let (options, folder, backup) = (&options, &folder, &backup);
            scope.spawn(move || {
                let mut db = InfiniteDb::open_with(folder(company), options()).unwrap();
                for turn in 0..12 {
                    let session = db.open_session().unwrap();
                    let claims = (0..IDS).map(|id| record(company, id, turn)).collect();
                    db.assert_claims(&session, claims).unwrap();
                    db.commit(&session).unwrap();
                    drop(session);
                    only_own(&db, company);
                    if turn == 5 {
                        // Closed and opened while the others go on.
                        drop(db);
                        db = InfiniteDb::open_with(folder(company), options()).unwrap();
                    }
                }
                db.backup(backup(company)).unwrap();
                assert_eq!(db.fetch(NodeId::from_raw(0), ReadView::Live).len(), 12);
            });
        }
    });
    for company in 0..COMPANIES {
        // An encrypted database shows nobody's, its own neither.
        let encrypted = folder(company).join("meta/keys.bin").exists();
        let shown = if encrypted { vec![] } else { vec![company] };
        assert_eq!(marks_in(&folder(company)), shown);
        assert_eq!(marks_in(&backup(company)), shown);
        let restored = InfiniteDb::open(backup(company)).unwrap();
        only_own(&restored, company);
    }
}

/// The same folder under another name is still the same folder.
#[cfg(unix)]
#[test]
fn a_folder_is_not_opened_twice_through_a_link() {
    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("project");
    let _db = InfiniteDb::open(&real).unwrap();
    let link = root.path().join("alias");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    assert!(InfiniteDb::open(&link).is_err());
    assert!(InfiniteDb::open(real.join("..").join("project")).is_err());
}
