//! Breaking it on purpose: kill the process, fill the disk, damage files,
//! move the clock, starve it of memory. The question is never whether it
//! fails but whether it says so and keeps what it promised.
//!
//! Every commit writes one group: `GROUP` claims in many shards that carry
//! the commit's number. After a crash a group is there whole or not at all,
//! and a group whose commit returned must be there.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use infinite_db::catalog::CompactionPolicy;
use infinite_db::{
    Claim, InfiniteDb, IngestOptions, OpenOptions, ReadView, TagId, TagSet, WriteSession,
};

use crate::util::*;

const GROUP: u128 = 7;

fn member(group: u64, at: u128) -> Claim {
    let mut tags = TagSet::new();
    tags.insert(TagId(1), group);
    node(group as u128 * 100 + at).with_tags(tags)
}

/// The groups in `db`, or what is wrong with them.
pub fn groups(db: &InfiniteDb) -> Result<Vec<u64>, String> {
    let mut found: BTreeMap<u64, u128> = BTreeMap::new();
    for raw in db.live_ids(S, None, ReadView::Live) {
        let group = (raw.raw() / 100) as u64;
        let claim = db
            .fetch_latest(raw, ReadView::Live)
            .ok_or(format!("{raw:?} listed, not found"))?;
        if claim.tags().get(TagId(1)) != Some(group) || claim.payload() != [7; 64] {
            return Err(format!("{raw:?} reads back changed"));
        }
        *found.entry(group).or_default() += 1;
    }
    match found.iter().find(|(_, count)| **count != GROUP) {
        Some((group, count)) => Err(format!(
            "group {group} is {count} of {GROUP}: half a commit"
        )),
        None => Ok(found.into_keys().collect()),
    }
}

/// Acked groups must all be there.
pub fn missing(found: &[u64], acked: u64) -> Option<u64> {
    (0..acked).find(|group| found.binary_search(group).is_err())
}

fn options(seed: u64) -> OpenOptions {
    let mut options = OpenOptions {
        checkpoint_commits: 1 + seed % 20,
        checkpoint_overhead: None,
        memory_budget: seed.is_multiple_of(2).then_some(2 << 20),
        saved_catalogue: seed % 5 < 2,
        ..Default::default()
    };
    if !seed.is_multiple_of(3) {
        // A block every few commits, so kills land while one is written.
        options.io.hot_segment_seal_threshold = 5 + seed as usize % 40;
    }
    options
}

/// The child: commit groups from `next` on until killed, naming each one
/// once its commit has returned. Splits, seals and compacts on the way. With
/// `WRITER_GOES_ON` an error is no reason to stop: a commit that failed is
/// tried again, as a server would.
pub fn writer(dir: &str, next: u64, seed: u64) {
    let goes_on = std::env::var_os("WRITER_GOES_ON").is_some();
    let db = InfiniteDb::open_with(dir, options(seed)).unwrap();
    let mut out = std::io::stdout();
    let mut rng = Rng(seed);
    let session = db.open_session().unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut rng = Rng(seed + 1);
            loop {
                std::thread::sleep(Duration::from_millis(rng.below(30)));
                let shards = db.inner().occupancy().len();
                match rng.below(4) {
                    0 if shards < 30 => {
                        drop(db.inner().split_live(rng.below(shards as u64) as u16))
                    }
                    chore => {
                        let done = match chore {
                            1 => db.inner().compact(CompactionPolicy::KeepAll),
                            2 => db.inner().seal(),
                            _ => db.inner().checkpoint(),
                        };
                        if !goes_on {
                            done.unwrap();
                        }
                    }
                }
            }
        });
        for group in next..=u64::MAX {
            let own = (rng.below(2) == 0).then(|| db.open_session().unwrap());
            let session = own.as_ref().unwrap_or(&session);
            let write = |session: &WriteSession| {
                db.assert_claims(session, (0..GROUP).map(|at| member(group, at)).collect())?;
                db.commit(session)
            };
            if let Err(err) = write(session) {
                assert!(goes_on, "{err}");
                eprintln!("group {group}: {err}");
                // The claims may have been committed all the same. The same
                // group again does no harm.
                loop {
                    let fresh = db.open_session().unwrap();
                    match write(&fresh) {
                        Ok(_) => break,
                        Err(err) => eprintln!("group {group} again: {err}"),
                    }
                }
            }
            writeln!(out, "{group}").unwrap();
            out.flush().unwrap();
        }
    });
}

pub fn kill(rounds: u64) {
    println!("\n# kill: {rounds} rounds");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let mut rng = Rng(99);
    let mut acked = 0;
    let (mut during_open, mut unacked, mut bad) = (0, 0, 0);
    let mut reopen = Vec::new();
    for round in 0..rounds {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["writer", &path, &acked.to_string(), &round.to_string()])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_micros(rng.below(150_000)));
        let gone = child.try_wait().unwrap().is_some();
        child.kill().ok();
        child.wait().unwrap();
        if gone {
            bad += 1;
            let mut said = String::new();
            std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut said).ok();
            println!(
                "BAD round {round}: the writer stopped by itself: {}",
                said.chars().take(600).collect::<String>()
            );
        }
        let last = BufReader::new(child.stdout.take().unwrap())
            .lines()
            .map_while(Result::ok)
            .last();
        match last.and_then(|line| line.parse::<u64>().ok()) {
            Some(group) => acked = group + 1,
            None => during_open += 1,
        }
        let (took, db) = time(|| InfiniteDb::open_with(&path, options(round)));
        reopen.push(took);
        let found = match db.map_err(|err| err.to_string()).and_then(|db| groups(&db)) {
            Ok(found) => found,
            Err(err) => {
                println!("BAD round {round}: {err}");
                std::process::exit(1);
            }
        };
        if let Some(group) = missing(&found, acked) {
            println!("BAD round {round}: group {group} was acked and is gone");
            std::process::exit(1);
        }
        // Written whole, killed before it could say so.
        let next = found.last().map_or(0, |last| last + 1);
        unacked += next - acked;
        acked = next;
    }
    println!(
        "  {acked} commits survived {rounds} kills ({during_open} before the first commit); {unacked} were whole but not yet acked; {bad} stopped by themselves; reopen p50 {:.0} max {:.0} ms",
        percentile(&mut reopen, 0.5),
        percentile(&mut reopen, 1.0)
    );
}

/// `path` is on a small file system. Fill it, try everything, then ask the
/// caller to make room and check that nothing acked is lost.
pub fn full(path: &str) {
    println!("\n# full disk at {path}");
    let db = InfiniteDb::open(path).unwrap();
    let mut acked = 0u64;
    let fill = |db: &InfiniteDb, acked: &mut u64| -> String {
        let session = match db.open_session() {
            Ok(session) => session,
            Err(err) => return format!("open_session: {err}"),
        };
        loop {
            let claims = (0..GROUP).map(|at| member(*acked, at)).collect();
            if let Err(err) = db.assert_claims(&session, claims) {
                return format!("assert: {err}");
            }
            match db.commit(&session) {
                Ok(_) => *acked += 1,
                Err(err) => return format!("commit: {err}"),
            }
        }
    };
    let said = fill(&db, &mut acked);
    println!("  first refusal, after {acked} commits: {said}");
    let report = |what: &str, result: Result<(), String>| {
        let read = groups(&db)
            .err()
            .map(|err| format!(" [reads now: BAD: {err}]"));
        let said = result.err().unwrap_or("ok".into());
        println!("  {what}: {said}{}", read.unwrap_or_default());
    };
    report("read while full", groups(&db).map(drop));
    report("seal", db.inner().seal().map_err(|e| e.to_string()));
    report(
        "compact",
        db.inner()
            .compact(CompactionPolicy::KeepAll)
            .map_err(|e| e.to_string()),
    );
    report(
        "split",
        db.inner()
            .split_live(0)
            .map(drop)
            .map_err(|e| e.to_string()),
    );
    report(
        "checkpoint",
        db.inner().checkpoint().map_err(|e| e.to_string()),
    );
    println!("  health: {:?}", db.checkpoint_health());
    let verdict = |db: &InfiniteDb, acked: u64| match groups(db) {
        Ok(found) => match missing(&found, acked) {
            Some(group) => format!("BAD: acked group {group} is gone"),
            None => format!("all {acked} acked commits present ({} found)", found.len()),
        },
        Err(err) => format!("BAD: {err}"),
    };
    println!("  still open: {}", verdict(&db, acked));
    drop(db);
    match InfiniteDb::open(path) {
        Ok(db) => println!("  reopen while full: {}", verdict(&db, acked)),
        Err(err) => println!("  reopen while full: refused: {err}"),
    }
    println!("ROOM");
    std::io::stdout().flush().unwrap();
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    match InfiniteDb::open(path) {
        Ok(db) => {
            println!("  after making room: {}", verdict(&db, acked));
            let session = db.open_session().unwrap();
            let next = groups(&db)
                .ok()
                .and_then(|g| g.last().copied())
                .unwrap_or(0)
                + 1;
            db.assert_claims(&session, (0..GROUP).map(|at| member(next, at)).collect())
                .unwrap();
            println!(
                "  and it takes commits again: {}",
                db.commit(&session).is_ok()
            );
        }
        Err(err) => println!("  after making room: BAD: refused: {err}"),
    }
}

pub fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.metadata().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

pub fn files(at: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = std::fs::read_dir(at)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            files(&path, out);
        } else {
            out.push(path);
        }
    }
}

/// Commits on the branch the damage test forks, and where their ids start.
const DRAFTED: u64 = 4;
const BIG_GROUP: u64 = 1_000_000;

/// Damage one file at a time, `tries` ways each, and see what is said.
pub fn damage(tries: u64) {
    println!("\n# damage: {tries} bit flips and {tries} cuts in each file");
    for crashed in [false, true] {
        let good = tempfile::tempdir().unwrap();
        let db = InfiniteDb::open(good.path()).unwrap();
        let session = db.open_session().unwrap();
        let count = 600;
        for group in 0..count {
            db.assert_claims(&session, (0..GROUP).map(|at| member(group, at)).collect())
                .unwrap();
            db.commit(&session).unwrap();
            if group == 300 {
                db.inner().seal().unwrap();
            }
        }
        let draft = db.fork_branch("draft", [S].into()).unwrap();
        for group in 0..DRAFTED {
            let mut session = db.open_branch_session(draft).unwrap();
            for at in 0..GROUP {
                session.assert_claim(member(BIG_GROUP + group, at)).unwrap();
            }
            session.commit().unwrap();
        }
        // A copy of the open files is what a killed process leaves behind.
        let kept = tempfile::tempdir().unwrap();
        if crashed {
            copy(good.path(), kept.path());
        }
        drop(session);
        drop(db);
        if !crashed {
            copy(good.path(), kept.path());
        }
        println!(
            "  {}",
            if crashed {
                "after a crash:"
            } else {
                "after a clean close:"
            }
        );
        let mut all = Vec::new();
        files(kept.path(), &mut all);
        let mut rng = Rng(4);
        let mut table: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
        for file in &all {
            let name = file.strip_prefix(kept.path()).unwrap().to_owned();
            let len = std::fs::metadata(file).unwrap().len();
            if len == 0 {
                continue;
            }
            for attempt in 0..tries * 2 {
                let cut = attempt % 2 == 1;
                let work = tempfile::tempdir().unwrap();
                copy(kept.path(), work.path());
                let target = work.path().join(&name);
                let mut bytes = std::fs::read(&target).unwrap();
                if cut {
                    bytes.truncate(rng.below(len) as usize);
                } else {
                    bytes[rng.below(len) as usize] ^= 1 << rng.below(8);
                }
                std::fs::write(&target, bytes).unwrap();
                let path = work.path().to_owned();
                let outcome = std::panic::catch_unwind(move || match InfiniteDb::open(&path) {
                    Err(err) => format!("refused: {}", family(&err.to_string())),
                    Ok(db) => {
                        let told = !db.inner().quarantined_blocks().is_empty()
                            || !db.inner().quarantined_session_wals().is_empty()
                            || !db.inner().torn_session_wals().is_empty()
                            || !db.inner().torn_branch_logs().is_empty()
                            || db.checkpoint_health().is_some();
                        let fork = db.branches().into_iter().find(|b| b.name == "draft");
                        let fork = match fork.map(|b| db.branch_view(b.id)) {
                            Some(Err(err)) => {
                                return format!("branch refused: {}", family(&err.to_string()));
                            }
                            Some(Ok(view)) => {
                                view.changed().count() as u64 == DRAFTED * GROUP as u64
                            }
                            None => false,
                        };
                        match groups(&db) {
                            Ok(found) if found.len() as u64 == count && fork => {
                                "no harm done".into()
                            }
                            Ok(found) if found.len() as u64 == count => {
                                format!("BRANCH COMMITS LOST, told={told}")
                            }
                            Ok(_) => format!("COMMITS LOST, told={told}"),
                            Err(err) if err.contains("changed") => {
                                format!("WRONG CONTENT, told={told}")
                            }
                            Err(_) => format!("PART OF A COMMIT, told={told}"),
                        }
                    }
                });
                let outcome = outcome.unwrap_or_else(|_| "PANIC".into());
                let kind = kind_of(&name.to_string_lossy());
                let how = if cut { "cut short" } else { "bit flip" };
                *table
                    .entry(format!("{kind} ({how})"))
                    .or_default()
                    .entry(outcome)
                    .or_default() += 1;
            }
        }
        for (what, outcomes) in table {
            let text: Vec<String> = outcomes.iter().map(|(o, n)| format!("{o} ×{n}")).collect();
            println!("    {what:<38} {}", text.join("; "));
        }
    }
}

/// File name with its numbers and hashes folded together.
fn kind_of(name: &str) -> String {
    let folded: String = name
        .chars()
        .map(|c| if c.is_ascii_digit() { '#' } else { c })
        .collect();
    let mut out = String::new();
    for c in folded.chars() {
        if c != '#' || !out.ends_with('#') {
            out.push(c);
        }
    }
    if out.starts_with("blocks/") {
        "blocks/*".into()
    } else {
        out
    }
}

fn family(text: &str) -> String {
    // Without paths: each try has its own directory.
    let words: Vec<_> = text.split(' ').filter(|w| !w.contains('/')).collect();
    let folded = kind_of(&words.join(" "));
    folded.chars().take(70).collect()
}

/// `size` links under a memory budget of `mib` (0 for none).
pub fn starve(size: usize, mib: u64) {
    println!("\n# starve: {size} links, budget {mib} MiB");
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open_with(dir.path(), big_options(mib)).unwrap();
    let load = ms(|| {
        db.inner()
            .ingest(
                (0..size).map(|i| big_link(i, size)),
                IngestOptions::default(),
            )
            .unwrap();
        db.wait_indexes().unwrap();
    });
    println!(
        "  load {:.0} s ({:.0}/s), {:.0} MiB RAM, {:.0} held",
        load / 1e3,
        size as f64 / load * 1e3,
        rss_mib(),
        held_mib()
    );
    look_up(&db, size);
    drop(db);
    if std::env::var("KEEP").is_ok() {
        println!("  kept {}", dir.keep().display());
    }
}

/// Options of the large databases. `CATALOGUE` in the environment turns on
/// saved catalogues.
fn big_options(mib: u64) -> OpenOptions {
    OpenOptions {
        memory_budget: (mib > 0).then_some(mib << 20),
        saved_catalogue: std::env::var_os("CATALOGUE").is_some(),
        ..Default::default()
    }
}

/// Link number `i` of `size`.
fn big_link(i: usize, size: usize) -> Claim {
    let mut rng = Rng(i as u64);
    let (a, b) = (
        rng.below(size as u64 / 10) as u128,
        rng.below(size as u64 / 10) as u128,
    );
    link(BIG + i as u128, a, if a == b { size as u128 } else { b })
}

/// Look links up and list the links of their first node, 5,000 times.
fn look_up(db: &InfiniteDb, size: usize) {
    let mut rng = Rng(3);
    let mut looks = Vec::new();
    let mut lists = Vec::new();
    for _ in 0..5000 {
        let i = rng.below(size as u64) as usize;
        let wanted = big_link(i, size);
        let (took, got) = time(|| db.fetch_latest(wanted.id(), ReadView::Live).unwrap());
        assert_eq!(got.endpoints(), wanted.endpoints());
        looks.push(took);
        let end = wanted.endpoints()[0].node();
        let (took, rows) = time(|| db.incident(end, None, None, ReadView::Live).unwrap());
        assert!(rows.iter().any(|(id, _)| *id == wanted.id()));
        lists.push(took);
    }
    println!(
        "  look up p50 {:.3} p99 {:.3} ms, list links p50 {:.3} p99 {:.3} ms, {:.0} MiB RAM",
        percentile(&mut looks, 0.5),
        percentile(&mut looks, 0.99),
        percentile(&mut lists, 0.5),
        percentile(&mut lists, 0.99),
        rss_mib()
    );
}

/// Open `dir` in a fresh process and say what it costs. With the `size` it
/// was made with, look links up as well.
pub fn reopen(dir: &str, mib: u64, size: usize) {
    let options = big_options(mib);
    let (took, db) = time(|| InfiniteDb::open_with(dir, options).unwrap());
    println!(
        "  reopen in a fresh process: {:.1} s, {:.0} MiB RAM, {:.0} held",
        took / 1e3,
        rss_mib(),
        held_mib()
    );
    if size > 0 {
        look_up(&db, size);
    }
    drop(db);
}

/// One step of the clock test: open, look, commit with a new session.
pub fn clock(dir: &str, group: u64) {
    let db = match InfiniteDb::open(dir) {
        Ok(db) => db,
        Err(err) => return println!("  open refused: {err}"),
    };
    let before = groups(&db).map(|g| g.len()).unwrap_or(0);
    let session = db.open_session().unwrap();
    // The first claim edits one id over and over: last write must win.
    let hot = in_space_two(group);
    let wrote = db
        .assert_claims(
            &session,
            (0..GROUP)
                .map(|at| member(group, at))
                .chain([hot])
                .collect(),
        )
        .and_then(|_| db.commit(&session));
    let now = db
        .fetch_latest(id(u128::MAX), ReadView::Live)
        .map(|c| c.payload()[0]);
    println!(
        "  {before} groups readable; commit: {}; the edited id shows edit {now:?}, wrote {group}",
        wrote
            .map(|done| format!("ok, superseded={:?}", done.superseded.len()))
            .unwrap_or_else(|e| e.to_string())
    );
}

fn in_space_two(group: u64) -> Claim {
    crate::truth::in_scope(
        &node(u128::MAX).with_payload(vec![group as u8]),
        infinite_db::SpaceId(2),
    )
}

/// The disk fills during a seal, someone makes room, and the program just
/// carries on. Is everything still there after the next restart?
pub fn recover(path: &str) {
    println!("\n# full disk, then room again, without a restart");
    let db = InfiniteDb::open(path).unwrap();
    let session = db.open_session().unwrap();
    let write = |group: u64| -> Result<(), String> {
        let claims = (0..GROUP).map(|at| member(group, at)).collect();
        db.assert_claims(&session, claims)
            .map_err(|e| e.to_string())?;
        db.commit(&session).map(drop).map_err(|e| e.to_string())
    };
    let mut acked = 0;
    while let Ok(()) = write(acked) {
        acked += 1;
    }
    println!("  {acked} commits acked, then the disk is full");
    println!("  seal: {:?}", db.inner().seal().map_err(|e| e.to_string()));
    println!("ROOM");
    std::io::stdout().flush().unwrap();
    std::io::stdin().read_line(&mut String::new()).unwrap();
    let mut more = 0;
    let mut said = None;
    for group in acked + 1..acked + 301 {
        match write(group) {
            Ok(()) => more += 1,
            Err(err) => said = Some(err),
        }
    }
    println!("  room again: {more} of 300 more commits acked, refusals: {said:?}");
    println!("  seal: {:?}", db.inner().seal().map_err(|e| e.to_string()));
    println!(
        "  checkpoint: {:?}",
        db.inner().checkpoint().map_err(|e| e.to_string())
    );
    let lost = |db: &InfiniteDb| {
        (0..acked)
            .flat_map(|g| (0..GROUP).map(move |at| (g, at)))
            .filter(|(g, at)| {
                db.fetch_latest(member(*g, *at).id(), ReadView::Live)
                    .is_none()
            })
            .count()
    };
    println!(
        "  acked claims missing while open: {} of {}",
        lost(&db),
        acked as u128 * GROUP
    );
    drop(session);
    drop(db);
    match InfiniteDb::open(path) {
        Ok(db) => println!("  acked claims missing after a restart: {}", lost(&db)),
        Err(err) => println!("  restart refused: {err}"),
    }
}
