//! Backups of an open database, and putting one back (D-050-95).
//!
//! [`Database::backup`](crate::Database::backup) copies files as they are. A
//! sealed block never changes, so blocks are copied while commits go on. Then
//! commits wait for a checkpoint and for the copy of the logs and small
//! files, which are bounded by the seal limits and not by the size of the
//! database. `commits.bin` grows with the history, but only at its end: it is
//! opened in the pause and read after it, up to the length it had.
//!
//! A backup is a database folder with one more file, `backup.manifest`: the
//! length and hash of every other file. [`verify`] and [`restore`] check
//! them, so damage to the backup is found before it takes the place of
//! anything.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, Read, Write as _};
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::copy::{files_under, number, partial_path, refused};
use crate::engine_error::EngineError;
use crate::routing::Router;
use crate::sealed::{DbRoot, Root};
use crate::writer_map::WriterMap;
use crate::{block_codec, branch_overlay, checkpoint, commit_log, folder_lock, shard_log};

pub(crate) const MANIFEST: &str = "backup.manifest";
const FIRST_LINE: &str = "infinite-db backup 1";

/// What a backup or a restore copied, or a check read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct BackupReport {
    pub files: usize,
    pub bytes: u64,
    /// How long commits had to wait. Zero but for a backup.
    pub paused: Duration,
    /// Files that are damaged in the database itself, and how. They are in
    /// the backup as they are, so an older backup may hold the only good
    /// copy. Empty but for a backup: a restore fails on damage.
    pub damaged: Vec<(PathBuf, String)>,
}

/// Read the backup at `path` through and compare it with its manifest. Needs
/// no key, also for an encrypted database. A backup that was opened as a
/// database and written on no longer agrees.
pub fn verify(path: impl AsRef<Path>) -> Result<BackupReport, EngineError> {
    let path = path.as_ref();
    let mut report = BackupReport::default();
    for (name, entry) in &read_manifest(path)? {
        entry.expect(name, copy_hashed(&path.join(name), None)?)?;
        report.files += 1;
        report.bytes += entry.len;
    }
    Ok(report)
}

/// Copy the backup at `from` into a database at `to`, which must not exist
/// or be empty. The backup is left as it is.
///
/// Each file is checked against the manifest on the way, and the database
/// appears at `to` once it is complete and synced; until then it is `to`
/// with `.partial` at the end.
///
/// It is the same replica as the one the backup was made of, as it was then.
/// Use it in place of that one. A second database to write on beside it is a
/// new one, filled with [`Database::import_batch`](crate::Database::import_batch).
pub fn restore(from: impl AsRef<Path>, to: impl AsRef<Path>) -> Result<BackupReport, EngineError> {
    let from = from.as_ref();
    let manifest = read_manifest(from)?;
    into_place(to.as_ref(), |partial| {
        let mut report = BackupReport::default();
        for (name, entry) in &manifest {
            let copy = partial.join(name);
            make_parent(&copy)?;
            entry.expect(name, copy_hashed(&from.join(name), Some(&copy))?)?;
            report.files += 1;
            report.bytes += entry.len;
        }
        Ok(report)
    })
}

/// Build a backup of the open database `old` at `to`. `run` copies with
/// what it is given and returns how long it made commits wait.
pub(crate) fn build(
    old: &DbRoot,
    to: &Path,
    run: impl FnOnce(&mut Copying) -> Result<Duration, EngineError>,
) -> Result<BackupReport, EngineError> {
    into_place(to, |partial| {
        if partial
            .canonicalize()?
            .starts_with(old.path().canonicalize()?)
        {
            return Err(refused("a backup cannot be inside its database".into()));
        }
        let mut copying = Copying {
            old,
            new: DbRoot::new(partial, old.vault().cloned()),
            manifest: BTreeMap::new(),
            copied: Vec::new(),
            commits: None,
            damaged: Vec::new(),
        };
        let paused = run(&mut copying)?;
        copying.finish(paused)
    })
}

/// Run `build` on a new folder beside `to`, sync every directory in it and
/// give it its name. On an error nothing is left.
fn into_place<T>(
    to: &Path,
    build: impl FnOnce(&Path) -> Result<T, EngineError>,
) -> Result<T, EngineError> {
    if to.exists() && std::fs::read_dir(to)?.next().is_some() {
        return Err(refused(format!("{} is not empty", to.display())));
    }
    let partial = partial_path(to)?;
    if let Some(parent) = partial.parent() {
        crate::fsio::create_dir_all(parent)?;
    }
    if let Err(err) = std::fs::create_dir(&partial) {
        if err.kind() == io::ErrorKind::AlreadyExists {
            return Err(refused(format!(
                "{} is left from a copy that was stopped, or one is running; \
                 delete it if none is",
                partial.display()
            )));
        }
        return Err(err.into());
    }
    let built = build(&partial).and_then(|built| {
        sync_dirs(&partial)?;
        if to.exists() {
            // Empty, as checked above; this fails if it no longer is.
            std::fs::remove_dir(to)?;
        }
        std::fs::rename(&partial, to)?;
        crate::fsio::sync_parent(to)?;
        Ok(built)
    });
    if built.is_err() {
        let _ = std::fs::remove_dir_all(&partial);
    }
    built
}

fn sync_dirs(dir: &Path) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            sync_dirs(&entry.path())?;
        }
    }
    crate::fsio::sync_dir(dir)
}

fn make_parent(path: &Path) -> io::Result<()> {
    path.parent().map_or(Ok(()), std::fs::create_dir_all)
}

/// A backup under way.
pub(crate) struct Copying<'a> {
    old: &'a DbRoot,
    new: DbRoot,
    manifest: BTreeMap<String, Entry>,
    /// Copied in the pause, and neither synced nor read back yet.
    copied: Vec<String>,
    /// `commits.bin` and its length in the pause.
    commits: Option<(File, u64)>,
    damaged: Vec<(PathBuf, String)>,
}

const COMMITS: &str = "meta/commits.bin";

impl Copying<'_> {
    /// Copy the blocks of `router`'s shards that are not copied yet. Commits
    /// may go on, and blocks may be added, but none may be removed.
    pub(crate) fn blocks(&mut self, router: &Router) -> Result<(), EngineError> {
        for leaf in router.leaves() {
            let folder = format!("shards/{}/blocks", leaf.shard);
            let entries = match std::fs::read_dir(self.old.path().join(&folder)) {
                Ok(entries) => entries,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };
            for entry in entries {
                let path = entry?.path();
                if path.extension().is_none_or(|ext| ext != "blk") {
                    continue;
                }
                let file = path.file_name().unwrap_or_default().to_string_lossy();
                let name = format!("{folder}/{file}");
                if self.manifest.contains_key(&name) {
                    continue;
                }
                let bytes = std::fs::read(&path)?;
                if let Err(err) = block_codec::check_block(self.old, &path, &bytes) {
                    self.damaged.push((path.clone(), err.to_string()));
                }
                let copy = self.new.path().join(&name);
                make_parent(&copy)?;
                let mut out = File::create(&copy)?;
                out.write_all(&bytes)?;
                out.sync_all()?;
                self.manifest.insert(name, Entry::of(&bytes));
            }
        }
        Ok(())
    }

    /// Copy everything else, right after a checkpoint and with every writer
    /// waiting. `logs` are the session logs a checkpoint does not cover. The
    /// slow part, syncing, is left for [`Self::finish`].
    pub(crate) fn rest(
        &mut self,
        router: &Router,
        logs: &BTreeSet<u32>,
    ) -> Result<(), EngineError> {
        // What was sealed since.
        self.blocks(router)?;
        let shards: BTreeSet<u16> = router.leaves().iter().map(|leaf| leaf.shard).collect();
        let mut files = Vec::new();
        files_under(self.old.path(), self.old.path(), &mut files)?;
        for (name, path) in files {
            if !is_wanted(&name, &shards, logs) {
                continue;
            }
            if name == COMMITS {
                let file = File::open(&path)?;
                let len = file.metadata()?.len();
                self.commits = Some((file, len));
                continue;
            }
            let copy = self.new.path().join(&name);
            make_parent(&copy)?;
            match std::fs::copy(&path, &copy) {
                Ok(_) => self.copied.push(name),
                // A cache that was just dropped. The logs are measured below.
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    let _ = std::fs::remove_file(&copy);
                }
                Err(err) => return Err(err.into()),
            }
        }
        let record = checkpoint::load(&self.new)?
            .ok_or_else(|| refused("the database has no checkpoint".into()))?;
        let whole =
            record.shards.iter().all(|(shard, len)| {
                checkpoint::current_shard_len(&self.new, (*shard).into()) == *len
            }) && self.commits.as_ref().map_or(0, |(_, len)| *len) == record.commits_len;
        if !whole {
            return Err(refused("the logs changed while they were copied".into()));
        }
        Ok(())
    }

    /// Sync and check what was copied in the pause, and write the manifest.
    fn finish(mut self, paused: Duration) -> Result<BackupReport, EngineError> {
        if let Some((file, len)) = self.commits.take() {
            let copy = self.new.path().join(COMMITS);
            make_parent(&copy)?;
            let mut out = File::create(&copy)?;
            if io::copy(&mut file.take(len), &mut out)? != len {
                return Err(refused("commits.bin became shorter".into()));
            }
            self.copied.push(COMMITS.into());
        }
        for name in std::mem::take(&mut self.copied) {
            let copy = self.new.path().join(&name);
            // Written through another handle, so it needs one that may write.
            File::options().write(true).open(&copy)?.sync_all()?;
            let entry = copy_hashed(&copy, None)?;
            if let Some(why) = self.check(&name, entry.len)? {
                self.damaged.push((self.old.path().join(&name), why));
            }
            self.manifest.insert(name, entry);
        }
        let mut file = File::create(self.new.path().join(MANIFEST))?;
        file.write_all(manifest_text(&self.manifest).as_bytes())?;
        file.sync_all()?;
        Ok(BackupReport {
            files: self.manifest.len(),
            bytes: self.manifest.values().map(|entry| entry.len).sum(),
            paused,
            damaged: self.damaged,
        })
    }

    /// Why the log `name` of the copy cannot be read, if it cannot.
    fn check(&self, name: &str, len: u64) -> Result<Option<String>, EngineError> {
        let parts: Vec<&str> = name.split('/').collect();
        let read = match parts.as_slice() {
            ["shards", log] if log.ends_with(".log") => {
                shard_log::load(&self.new, number(log, ".log")?, Some(len)).map(drop)
            }
            ["branches", log] if log.ends_with(".ovl") => {
                let id = crate::branch::BranchId(number(log, ".ovl")?);
                return Ok(branch_overlay::check_log(&self.new, id));
            }
            ["meta", "writers.bin"] => WriterMap::load(&self.new).map(drop),
            _ if name == COMMITS => commit_log::check(&self.new, len),
            _ => Ok(()),
        };
        Ok(read.err().map(|err| err.to_string()))
    }
}

/// Whether a backup needs the file `name`, besides blocks.
fn is_wanted(name: &str, shards: &BTreeSet<u16>, logs: &BTreeSet<u32>) -> bool {
    let parts: Vec<&str> = name.split('/').collect();
    let file = *parts.last().expect("a file has a name");
    // An interrupted write, and copies of logs that were found damaged.
    if file.ends_with(".tmp") || file.ends_with(".torn") || file.contains(".damaged") {
        return false;
    }
    let stem = |suffix| file.strip_suffix(suffix).unwrap_or_default();
    match parts.as_slice() {
        [folder_lock::NAME | MANIFEST] => false,
        // Made again at each open.
        ["index_runs", ..] => false,
        // It cuts session logs back, and those that matter end where they
        // should.
        ["meta", "durability_cut.bin"] => false,
        ["sessions", ..] => stem(".wal").parse().is_ok_and(|id| logs.contains(&id)),
        // The other shards were split, and the next open removes them.
        ["shards", _] => stem(".log").parse().is_ok_and(|id| shards.contains(&id)),
        // Blocks are copied apart. Their catalogues are made from them.
        ["shards", _, "blocks", _] => false,
        _ => true,
    }
}

/// What the manifest says of one file.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    len: u64,
    hash: blake3::Hash,
}

impl Entry {
    fn of(bytes: &[u8]) -> Self {
        Self {
            len: bytes.len() as u64,
            hash: blake3::hash(bytes),
        }
    }

    fn expect(&self, name: &str, found: Entry) -> Result<(), EngineError> {
        if *self == found {
            return Ok(());
        }
        Err(refused(format!(
            "{name} is not what was backed up: it is damaged, or was changed since"
        )))
    }
}

/// Read `from`, writing and syncing it as `to` if there is one.
fn copy_hashed(from: &Path, to: Option<&Path>) -> Result<Entry, EngineError> {
    let about = |err: io::Error| refused(format!("{}: {err}", from.display()));
    let mut file = File::open(from).map_err(about)?;
    let mut out = to.map(File::create).transpose()?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; 1 << 20];
    loop {
        let read = file.read(&mut buffer).map_err(about)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        if let Some(out) = &mut out {
            out.write_all(&buffer[..read])?;
        }
    }
    if let Some(out) = out {
        out.sync_all()?;
    }
    Ok(Entry {
        len: hasher.count(),
        hash: hasher.finalize(),
    })
}

/// One line for each file, and a last one that is the hash of the others.
fn manifest_text(entries: &BTreeMap<String, Entry>) -> String {
    let mut text = format!("{FIRST_LINE}\n");
    for (name, entry) in entries {
        let _ = writeln!(text, "{} {} {name}", entry.hash, entry.len);
    }
    let sum = blake3::hash(text.as_bytes());
    let _ = writeln!(text, "{sum}");
    text
}

fn read_manifest(backup: &Path) -> Result<BTreeMap<String, Entry>, EngineError> {
    let path = backup.join(MANIFEST);
    let bytes = std::fs::read(&path).map_err(|err| {
        refused(format!(
            "{} is not a complete backup: {MANIFEST}: {err}",
            backup.display()
        ))
    })?;
    parse_manifest(&bytes).ok_or_else(|| refused(format!("{} is damaged", path.display())))
}

fn parse_manifest(bytes: &[u8]) -> Option<BTreeMap<String, Entry>> {
    let text = std::str::from_utf8(bytes).ok()?.strip_suffix('\n')?;
    let (body, sum) = text.split_at(text.rfind('\n')? + 1);
    if blake3::Hash::from_hex(sum).ok()? != blake3::hash(body.as_bytes()) {
        return None;
    }
    let mut lines = body.lines();
    if lines.next()? != FIRST_LINE {
        return None;
    }
    let mut entries = BTreeMap::new();
    for line in lines {
        let mut parts = line.splitn(3, ' ');
        let hash = blake3::Hash::from_hex(parts.next()?).ok()?;
        let len = parts.next()?.parse().ok()?;
        let name = parts.next()?;
        // Anyone can write a manifest, and a restore must stay in its folder.
        let inside = Path::new(name)
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)));
        if !inside {
            return None;
        }
        entries.insert(name.to_owned(), Entry { len, hash });
    }
    Some(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_notices_every_changed_byte_and_stays_in_its_folder() {
        let entries = BTreeMap::from([
            ("meta/format_version.bin".to_owned(), Entry::of(b"abcd")),
            ("shards/0.log".to_owned(), Entry::of(b"")),
        ]);
        let text = manifest_text(&entries);
        assert_eq!(parse_manifest(text.as_bytes()), Some(entries));
        for at in 0..text.len() {
            let mut bad = text.clone().into_bytes();
            bad[at] ^= 1;
            assert_eq!(parse_manifest(&bad), None, "byte {at}");
            assert_eq!(parse_manifest(&text.as_bytes()[..at]), None, "cut at {at}");
        }
        for name in ["../out", "/etc/out", "a/../../out"] {
            let bad = BTreeMap::from([(name.to_owned(), Entry::of(b""))]);
            assert_eq!(parse_manifest(manifest_text(&bad).as_bytes()), None);
        }
    }
}
