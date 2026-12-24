//! Incidence rows spilled to sorted run files (D-050-58).
//!
//! An incidence partition keeps its newest rows in memory. Once they pass
//! a row budget, it sorts them by `(node, kind, claim, revision)` and writes
//! them to an immutable run file, then forgets them. A read of node x
//! looks in memory and in each run. A run keeps only a sparse fence of node
//! ids in memory, one per [`FENCE`] rows, so finding x's rows is a binary
//! search in memory and one positioned read from the file.
//!
//! Runs are derived data, rebuilt from the ledger at every open like the
//! rest of the indexes. They live in a scratch folder that open clears, so
//! a crash leaves nothing that has to be trusted or repaired. A run file is
//! deleted when the last snapshot that can read it is dropped. Merging
//! keeps every row: past cuts still read older revisions (D-050-36).
//!
//! In an encrypted database each [`FENCE`] rows are one sealed piece, under
//! a key that only this process holds: no later open reads a run (D-050-91).

use crate::sealed::{FileCipher, PIECE_EXTRA, Root};
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeSet, BinaryHeap};
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::incidence::IncidenceRow;
use crate::hlc::{HlcStamp, SessionId};
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Kind, Polarity};

/// Rows between two fence entries.
pub(crate) const FENCE: usize = 64;
/// Bytes of one encoded row.
const ROW_BYTES: usize = 16 + 16 + 18 + 4 + 8 + 1 + 4;
/// Rows decoded per read while merging.
const MERGE_CHUNK: usize = 4096;
/// Name of the scratch folder under the database root.
pub(crate) const RUNS_DIR: &str = "index_runs";

/// Where a database's partitions write their runs, and how many rows each
/// keeps in memory before spilling.
#[derive(Debug)]
pub(crate) struct Spill {
    dir: PathBuf,
    next: AtomicU64,
    cipher: Option<FileCipher>,
    /// Rows a partition keeps in memory before writing a run.
    pub(crate) rows: usize,
}

impl Spill {
    /// Clear `root`'s scratch folder (runs from an earlier open are never
    /// read again) and make a fresh one.
    pub(crate) fn create(root: &(impl Root + ?Sized), rows: usize) -> io::Result<Self> {
        let base = root.path().join(RUNS_DIR);
        if base.exists() {
            fs::remove_dir_all(&base)?;
        }
        fs::create_dir_all(&base)?;
        Ok(Self {
            dir: base,
            next: AtomicU64::new(0),
            cipher: match root.vault() {
                Some(_) => Some(FileCipher::ephemeral()?),
                None => None,
            },
            rows: rows.max(FENCE),
        })
    }

    fn run_file(&self) -> io::Result<RowFileWriter> {
        self.file("run", ROW_BYTES)
    }

    fn key_file(&self) -> io::Result<RowFileWriter> {
        self.file("keys", ENTRY_BYTES)
    }

    /// A new file of rows of `width` bytes.
    fn file(&self, prefix: &str, width: usize) -> io::Result<RowFileWriter> {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let path = self.dir.join(format!("{prefix}-{n:08}.idx"));
        // Each file's pieces are bound to its number and their place, so one
        // key serves them all.
        RowFileWriter::new(path, width, self.cipher.clone(), n)
    }
}

/// What the pieces of file `number` are bound to: its number and the piece's
/// place. A run holds far fewer than 2^40 pieces.
fn piece_id(number: u64, piece: u64) -> u64 {
    (number << 40) | piece
}

/// Rows of one width, one after another. In an encrypted database every
/// [`FENCE`] of them are one sealed piece, so a read starts at a multiple of
/// it.
struct RowFile {
    path: PathBuf,
    file: Option<File>,
    width: usize,
    cipher: Option<FileCipher>,
    number: u64,
}

impl Drop for RowFile {
    fn drop(&mut self) {
        // Close before removing: Windows cannot delete an open file.
        drop(self.file.take());
        let _ = fs::remove_file(&self.path);
    }
}

impl RowFile {
    /// A run is written by this process and never changes, so a failed read
    /// means the scratch folder was disturbed under us.
    fn unreadable(&self, err: &io::Error) -> ! {
        panic!("index run {} unreadable: {err}", self.path.display())
    }

    /// The bytes of the rows `from..to`. `from` is a multiple of [`FENCE`],
    /// and `to` is too or is the end of the file.
    fn read(&self, from: u64, to: u64) -> io::Result<Vec<u8>> {
        debug_assert_eq!(from % FENCE as u64, 0);
        let file = self.file.as_ref().expect("a live run keeps its file");
        let rows = (to - from) as usize;
        let Some(cipher) = &self.cipher else {
            let mut buf = vec![0u8; rows * self.width];
            read_exact_at(file, &mut buf, from * self.width as u64)?;
            return Ok(buf);
        };
        let full = FENCE * self.width + PIECE_EXTRA;
        let first = from / FENCE as u64;
        let mut buf = vec![0u8; rows * self.width + rows.div_ceil(FENCE) * PIECE_EXTRA];
        read_exact_at(file, &mut buf, first * full as u64)?;
        let mut out = Vec::with_capacity(rows * self.width);
        for (piece, bytes) in (first..).zip(buf.chunks(full)) {
            let rows = cipher.open(piece_id(self.number, piece), bytes);
            out.extend_from_slice(&rows.ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "index run does not decrypt")
            })?);
        }
        Ok(out)
    }
}

struct RowFileWriter {
    file: RowFile,
    out: BufWriter<File>,
    /// Rows waiting to fill a piece, when the file is sealed.
    waiting: Vec<u8>,
    pieces: u64,
}

impl RowFileWriter {
    fn new(
        path: PathBuf,
        width: usize,
        cipher: Option<FileCipher>,
        number: u64,
    ) -> io::Result<Self> {
        let out = BufWriter::with_capacity(1 << 20, File::create(&path)?);
        Ok(Self {
            file: RowFile {
                path,
                file: None,
                width,
                cipher,
                number,
            },
            out,
            waiting: Vec::new(),
            pieces: 0,
        })
    }

    fn push(&mut self, row: &[u8]) -> io::Result<()> {
        debug_assert_eq!(row.len(), self.file.width);
        if self.file.cipher.is_none() {
            return self.out.write_all(row);
        }
        self.waiting.extend_from_slice(row);
        if self.waiting.len() == FENCE * self.file.width {
            self.seal()?;
        }
        Ok(())
    }

    fn seal(&mut self) -> io::Result<()> {
        if let Some(cipher) = self
            .file
            .cipher
            .as_ref()
            .filter(|_| !self.waiting.is_empty())
        {
            let mut piece = Vec::with_capacity(self.waiting.len() + PIECE_EXTRA);
            let id = piece_id(self.file.number, self.pieces);
            cipher.seal(id, &self.waiting, &mut piece)?;
            self.out.write_all(&piece)?;
            self.pieces += 1;
            self.waiting.clear();
        }
        Ok(())
    }

    fn finish(mut self) -> io::Result<RowFile> {
        self.seal()?;
        // Reopen for reading; the writer handle closes here. Runs are
        // scratch, so no fsync: a crash discards the folder.
        drop(self.out.into_inner().map_err(|err| err.into_error())?);
        self.file.file = Some(File::open(&self.file.path)?);
        Ok(self.file)
    }
}

impl Drop for Spill {
    fn drop(&mut self) {
        // Runs still held by a reader keep their own file until they drop;
        // the next open clears whatever is left.
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// One immutable sorted run.
pub(crate) struct Run {
    file: RowFile,
    rows: u64,
    /// Kinds in this run, sorted; a row stores its index here.
    kinds: Vec<Kind>,
    /// First node of every [`FENCE`] rows.
    fences: Vec<NodeId>,
}

impl std::fmt::Debug for Run {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Run")
            .field("path", &self.file.path)
            .field("rows", &self.rows)
            .finish()
    }
}

fn order(a: &IncidenceRow, b: &IncidenceRow) -> CmpOrdering {
    (a.node, a.kind.as_str(), a.claim, a.revision).cmp(&(
        b.node,
        b.kind.as_str(),
        b.claim,
        b.revision,
    ))
}

/// Sort rows into run order.
pub(crate) fn sort_rows(rows: &mut [IncidenceRow]) {
    rows.sort_unstable_by(order);
}

pub(crate) fn polarity_byte(polarity: Polarity) -> u8 {
    match polarity {
        Polarity::Tail => 0,
        Polarity::Head => 1,
        Polarity::Neutral => 2,
    }
}

pub(crate) fn polarity_of(byte: u8) -> Polarity {
    match byte {
        0 => Polarity::Tail,
        1 => Polarity::Head,
        _ => Polarity::Neutral,
    }
}

fn encode(row: &IncidenceRow, kind: u32, out: &mut Vec<u8>) {
    let stamp = row.revision.stamp();
    out.extend_from_slice(&row.node.raw().to_le_bytes());
    out.extend_from_slice(&row.claim.raw().to_le_bytes());
    out.extend_from_slice(&stamp.physical_ms.to_le_bytes());
    out.extend_from_slice(&stamp.logical.to_le_bytes());
    out.extend_from_slice(&stamp.session.to_le_bytes());
    out.extend_from_slice(&stamp.sequence.to_le_bytes());
    out.extend_from_slice(&row.session.0.to_le_bytes());
    out.extend_from_slice(&row.space.0.to_le_bytes());
    out.push(polarity_byte(row.polarity));
    out.extend_from_slice(&kind.to_le_bytes());
}

fn take<const N: usize>(bytes: &[u8], at: &mut usize) -> [u8; N] {
    let out: [u8; N] = bytes[*at..*at + N].try_into().expect("row width");
    *at += N;
    out
}

fn node_at(bytes: &[u8]) -> NodeId {
    NodeId::from_raw(u128::from_le_bytes(
        bytes[..16].try_into().expect("row width"),
    ))
}

fn decode(bytes: &[u8], kinds: &[Kind]) -> IncidenceRow {
    let mut at = 0;
    let node = NodeId::from_raw(u128::from_le_bytes(take(bytes, &mut at)));
    let claim = NodeId::from_raw(u128::from_le_bytes(take(bytes, &mut at)));
    let stamp = HlcStamp {
        physical_ms: u64::from_le_bytes(take(bytes, &mut at)),
        logical: u16::from_le_bytes(take(bytes, &mut at)),
        session: u32::from_le_bytes(take(bytes, &mut at)),
        sequence: u32::from_le_bytes(take(bytes, &mut at)),
    };
    let session = SessionId(u32::from_le_bytes(take(bytes, &mut at)));
    let space = SpaceId(u64::from_le_bytes(take(bytes, &mut at)));
    let polarity = polarity_of(take::<1>(bytes, &mut at)[0]);
    let kind = u32::from_le_bytes(take(bytes, &mut at)) as usize;
    IncidenceRow {
        node,
        claim,
        polarity,
        space,
        revision: RevisionId::from_stamp(stamp),
        session,
        kind: kinds[kind].clone(),
    }
}

#[cfg(unix)]
pub(crate) fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
pub(crate) fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short run read",
            ));
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(())
}

/// Writes rows in run order and builds the fence as it goes.
struct RunWriter {
    out: RowFileWriter,
    kinds: Vec<Kind>,
    fences: Vec<NodeId>,
    rows: u64,
    buf: Vec<u8>,
}

impl RunWriter {
    fn new(spill: &Spill, kinds: Vec<Kind>) -> io::Result<Self> {
        Ok(Self {
            out: spill.run_file()?,
            kinds,
            fences: Vec::new(),
            rows: 0,
            buf: Vec::with_capacity(ROW_BYTES),
        })
    }

    fn push(&mut self, row: &IncidenceRow) -> io::Result<()> {
        if self.rows % FENCE as u64 == 0 {
            self.fences.push(row.node);
        }
        let kind = self
            .kinds
            .binary_search_by(|k| k.as_str().cmp(row.kind.as_str()))
            .expect("the run's kinds name every row's kind") as u32;
        self.buf.clear();
        encode(row, kind, &mut self.buf);
        self.out.push(&self.buf)?;
        self.rows += 1;
        Ok(())
    }

    fn finish(self) -> io::Result<Run> {
        Ok(Run {
            file: self.out.finish()?,
            rows: self.rows,
            kinds: self.kinds,
            fences: self.fences,
        })
    }
}

impl Run {
    /// Write `rows`, already in run order, to a new run.
    pub(crate) fn write(spill: &Spill, rows: &[IncidenceRow]) -> io::Result<Run> {
        let kinds: BTreeSet<&str> = rows.iter().map(|row| row.kind.as_str()).collect();
        let kinds: Vec<Kind> = kinds.into_iter().map(Kind::new).collect();
        let mut writer = RunWriter::new(spill, kinds)?;
        for row in rows {
            writer.push(row)?;
        }
        writer.finish()
    }

    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    /// Every row naming `node` (and `kind`, when given).
    pub(crate) fn rows_for(&self, node: NodeId, kind: Option<&Kind>) -> Vec<IncidenceRow> {
        // Blocks whose first node is below `node` may end with its rows;
        // the first block starting above it cannot hold any.
        let first = self
            .fences
            .partition_point(|fence| *fence < node)
            .saturating_sub(1);
        let end = self.fences.partition_point(|fence| *fence <= node);
        if end == 0 {
            return Vec::new();
        }
        let from = (first * FENCE) as u64;
        let to = (end * FENCE).min(self.rows as usize) as u64;
        let wanted_kind = match kind {
            Some(kind) => match self
                .kinds
                .binary_search_by(|k| k.as_str().cmp(kind.as_str()))
            {
                Ok(index) => Some(index as u32),
                Err(_) => return Vec::new(),
            },
            None => None,
        };
        let bytes = self
            .file
            .read(from, to)
            .unwrap_or_else(|err| self.file.unreadable(&err));
        bytes
            .chunks_exact(ROW_BYTES)
            .filter(|row| node_at(row) == node)
            .filter(|row| {
                wanted_kind.is_none_or(|want| {
                    u32::from_le_bytes(row[ROW_BYTES - 4..].try_into().expect("row width")) == want
                })
            })
            .map(|row| decode(row, &self.kinds))
            .collect()
    }

    /// Merge `runs` into one run, keeping every row.
    pub(crate) fn merge(spill: &Spill, runs: &[Arc<Run>]) -> io::Result<Run> {
        let kinds: BTreeSet<&str> = runs
            .iter()
            .flat_map(|run| run.kinds.iter().map(Kind::as_str))
            .collect();
        let kinds: Vec<Kind> = kinds.into_iter().map(Kind::new).collect();
        let mut writer = RunWriter::new(spill, kinds)?;
        let mut cursors: Vec<Cursor<'_>> = runs.iter().map(|run| Cursor::new(run)).collect();
        let mut heap = BinaryHeap::new();
        for (index, cursor) in cursors.iter_mut().enumerate() {
            if let Some(row) = cursor.next()? {
                heap.push(Head { row, index });
            }
        }
        while let Some(Head { row, index }) = heap.pop() {
            writer.push(&row)?;
            if let Some(next) = cursors[index].next()? {
                heap.push(Head { row: next, index });
            }
        }
        writer.finish()
    }
}

/// Reads one run front to back, a chunk at a time.
struct Cursor<'a> {
    run: &'a Run,
    at: u64,
    chunk: std::vec::IntoIter<IncidenceRow>,
}

impl<'a> Cursor<'a> {
    fn new(run: &'a Run) -> Self {
        Self {
            run,
            at: 0,
            chunk: Vec::new().into_iter(),
        }
    }

    fn next(&mut self) -> io::Result<Option<IncidenceRow>> {
        if let Some(row) = self.chunk.next() {
            return Ok(Some(row));
        }
        if self.at >= self.run.rows {
            return Ok(None);
        }
        let to = (self.at + MERGE_CHUNK as u64).min(self.run.rows);
        let bytes = self.run.file.read(self.at, to)?;
        self.at = to;
        let rows: Vec<IncidenceRow> = bytes
            .chunks_exact(ROW_BYTES)
            .map(|row| decode(row, &self.run.kinds))
            .collect();
        self.chunk = rows.into_iter();
        Ok(self.chunk.next())
    }
}

/// The smallest row first, for the merge heap.
struct Head {
    row: IncidenceRow,
    index: usize,
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == CmpOrdering::Equal
    }
}
impl Eq for Head {}
impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}
impl Ord for Head {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        order(&other.row, &self.row).then(other.index.cmp(&self.index))
    }
}

/// The runs a snapshot reads, oldest first. Cloning shares them.
#[derive(Debug, Clone, Default)]
pub(crate) struct Runs {
    pub(crate) runs: Arc<Vec<Arc<Run>>>,
    pub(crate) spill: Option<Arc<Spill>>,
    /// Spills that failed; the rows stayed in memory, so reads are unaffected.
    pub(crate) failures: u64,
}

impl PartialEq for Runs {
    fn eq(&self, other: &Self) -> bool {
        self.runs.len() == other.runs.len()
            && self
                .runs
                .iter()
                .zip(other.runs.iter())
                .all(|(a, b)| Arc::ptr_eq(a, b))
    }
}
impl Eq for Runs {}

impl Runs {
    /// Add a run, then merge from the newest end while a run is no more
    /// than twice the size of the one after it, so a partition keeps about
    /// log2(rows / budget) runs and each row is rewritten that many times.
    pub(crate) fn push(&mut self, run: Run) -> io::Result<()> {
        let spill = Arc::clone(self.spill.as_ref().expect("a spilling partition"));
        let mut runs: Vec<Arc<Run>> = self.runs.as_ref().clone();
        runs.push(Arc::new(run));
        while runs.len() >= 2 {
            let n = runs.len();
            if runs[n - 2].rows() > 2 * runs[n - 1].rows() {
                break;
            }
            let merged = Run::merge(&spill, &runs[n - 2..])?;
            runs.truncate(n - 2);
            runs.push(Arc::new(merged));
        }
        self.runs = Arc::new(runs);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Key runs: the shard views' tag index and scope sets (D-050-60).
// ---------------------------------------------------------------------------

/// Bytes of an entry's key: a family byte, then the scope, tag and value,
/// big-endian so byte order is numeric order.
pub(crate) const KEY_BYTES: usize = 24;
/// Bytes of one entry: the key, then the id.
const ENTRY_BYTES: usize = KEY_BYTES + 16;

/// A key run entry's key.
pub(crate) type EntryKey = [u8; KEY_BYTES];

const FAMILY_TAG: u8 = 0;
const FAMILY_LIVE: u8 = 1;
const FAMILY_EVER: u8 = 2;

fn key_with(family: u8, scope: SpaceId, tag: u32, value: u64) -> EntryKey {
    let mut key = [0u8; KEY_BYTES];
    key[0] = family;
    key[1..9].copy_from_slice(&scope.0.to_be_bytes());
    key[9..13].copy_from_slice(&tag.to_be_bytes());
    key[13..21].copy_from_slice(&value.to_be_bytes());
    key
}

/// The key of a tag index entry: ids live in `scope` with `tag` = `value`.
pub(crate) fn tag_key(scope: SpaceId, tag: crate::tags::TagId, value: u64) -> EntryKey {
    key_with(FAMILY_TAG, scope, tag.0, value)
}

/// The key of a live scope set entry.
pub(crate) fn live_key(scope: SpaceId) -> EntryKey {
    key_with(FAMILY_LIVE, scope, 0, 0)
}

/// The key of an ever-written scope set entry.
pub(crate) fn ever_key(scope: SpaceId) -> EntryKey {
    key_with(FAMILY_EVER, scope, 0, 0)
}

/// What an entry's key says about its id, for checking it against the
/// id's latest revision.
pub(crate) enum KeyMeaning {
    /// Live in `scope` with `tag` = `value`.
    Tag(SpaceId, crate::tags::TagId, u64),
    /// Live in `scope`.
    Live(SpaceId),
    /// Ever written in its scope: never goes stale.
    Ever,
}

pub(crate) fn meaning(key: &EntryKey) -> KeyMeaning {
    let scope = SpaceId(u64::from_be_bytes(key[1..9].try_into().expect("key width")));
    match key[0] {
        FAMILY_TAG => KeyMeaning::Tag(
            scope,
            crate::tags::TagId(u32::from_be_bytes(
                key[9..13].try_into().expect("key width"),
            )),
            u64::from_be_bytes(key[13..21].try_into().expect("key width")),
        ),
        FAMILY_LIVE => KeyMeaning::Live(scope),
        _ => KeyMeaning::Ever,
    }
}

/// One immutable sorted run of `(key, id)` entries. An entry is a
/// candidate: it was true when written. A read checks a tag or live entry
/// against the id's latest revision, so entries a later write made stale
/// are skipped, and a merge drops them.
pub(crate) struct KeyRun {
    file: RowFile,
    entries: u64,
    /// Key of every [`FENCE`]th entry.
    fences: Vec<EntryKey>,
}

impl std::fmt::Debug for KeyRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyRun")
            .field("path", &self.file.path)
            .field("entries", &self.entries)
            .finish()
    }
}

struct KeyRunWriter {
    out: RowFileWriter,
    fences: Vec<EntryKey>,
    entries: u64,
}

impl KeyRunWriter {
    fn new(spill: &Spill) -> io::Result<Self> {
        Ok(Self {
            out: spill.key_file()?,
            fences: Vec::new(),
            entries: 0,
        })
    }

    fn push(&mut self, key: &EntryKey, id: NodeId) -> io::Result<()> {
        if self.entries % FENCE as u64 == 0 {
            self.fences.push(*key);
        }
        let mut entry = [0u8; ENTRY_BYTES];
        entry[..KEY_BYTES].copy_from_slice(key);
        entry[KEY_BYTES..].copy_from_slice(&id.raw().to_be_bytes());
        self.out.push(&entry)?;
        self.entries += 1;
        Ok(())
    }

    fn finish(self) -> io::Result<KeyRun> {
        Ok(KeyRun {
            file: self.out.finish()?,
            entries: self.entries,
            fences: self.fences,
        })
    }
}

fn entry_of(bytes: &[u8]) -> (EntryKey, NodeId) {
    let key: EntryKey = bytes[..KEY_BYTES].try_into().expect("entry width");
    let id = NodeId::from_raw(u128::from_be_bytes(
        bytes[KEY_BYTES..ENTRY_BYTES]
            .try_into()
            .expect("entry width"),
    ));
    (key, id)
}

impl KeyRun {
    /// Write `entries`, sorted and without duplicates, to a new run.
    pub(crate) fn write(spill: &Spill, entries: &[(EntryKey, NodeId)]) -> io::Result<KeyRun> {
        let mut writer = KeyRunWriter::new(spill)?;
        for (key, id) in entries {
            writer.push(key, *id)?;
        }
        writer.finish()
    }

    pub(crate) fn entries(&self) -> u64 {
        self.entries
    }

    /// Every id this run holds under `key`, unchecked.
    pub(crate) fn ids_for(&self, key: &EntryKey) -> Vec<NodeId> {
        let first = self
            .fences
            .partition_point(|fence| fence < key)
            .saturating_sub(1);
        let end = self.fences.partition_point(|fence| fence <= key);
        if end == 0 {
            return Vec::new();
        }
        let from = (first * FENCE) as u64;
        let to = (end * FENCE).min(self.entries as usize) as u64;
        if from >= to {
            return Vec::new();
        }
        let bytes = self
            .file
            .read(from, to)
            .unwrap_or_else(|err| self.file.unreadable(&err));
        bytes
            .chunks_exact(ENTRY_BYTES)
            .map(entry_of)
            .filter(|(entry, _)| entry == key)
            .map(|(_, id)| id)
            .collect()
    }

    /// Merge `runs` into one, keeping the entries `keep` accepts and
    /// dropping duplicates.
    pub(crate) fn merge(
        spill: &Spill,
        runs: &[Arc<KeyRun>],
        keep: &dyn Fn(&EntryKey, NodeId) -> bool,
    ) -> io::Result<KeyRun> {
        let mut writer = KeyRunWriter::new(spill)?;
        let mut cursors: Vec<KeyCursor<'_>> = runs.iter().map(|run| KeyCursor::new(run)).collect();
        let mut heap = BinaryHeap::new();
        for (index, cursor) in cursors.iter_mut().enumerate() {
            if let Some(entry) = cursor.next()? {
                heap.push(std::cmp::Reverse((entry, index)));
            }
        }
        let mut last: Option<(EntryKey, NodeId)> = None;
        while let Some(std::cmp::Reverse((entry, index))) = heap.pop() {
            if last != Some(entry) && keep(&entry.0, entry.1) {
                writer.push(&entry.0, entry.1)?;
            }
            last = Some(entry);
            if let Some(next) = cursors[index].next()? {
                heap.push(std::cmp::Reverse((next, index)));
            }
        }
        writer.finish()
    }
}

struct KeyCursor<'a> {
    run: &'a KeyRun,
    at: u64,
    chunk: std::vec::IntoIter<(EntryKey, NodeId)>,
}

impl<'a> KeyCursor<'a> {
    fn new(run: &'a KeyRun) -> Self {
        Self {
            run,
            at: 0,
            chunk: Vec::new().into_iter(),
        }
    }

    fn next(&mut self) -> io::Result<Option<(EntryKey, NodeId)>> {
        if let Some(entry) = self.chunk.next() {
            return Ok(Some(entry));
        }
        if self.at >= self.run.entries {
            return Ok(None);
        }
        let to = (self.at + MERGE_CHUNK as u64).min(self.run.entries);
        let bytes = self.run.file.read(self.at, to)?;
        self.at = to;
        let entries: Vec<(EntryKey, NodeId)> =
            bytes.chunks_exact(ENTRY_BYTES).map(entry_of).collect();
        self.chunk = entries.into_iter();
        Ok(self.chunk.next())
    }
}

/// Where a shard writes its key runs and how many entries its maps hold
/// before it does.
#[derive(Debug)]
pub(crate) struct KeySpill {
    pub(crate) spill: Arc<Spill>,
    pub(crate) entries: usize,
}

/// A shard view's key runs, oldest first.
pub(crate) type KeyRuns = Arc<Vec<Arc<KeyRun>>>;

/// Add `run` to `runs`, merging from the newest end while a run is at most
/// twice the size of the one after it. `keep` drops stale entries.
pub(crate) fn push_key_run(
    spill: &Spill,
    runs: &KeyRuns,
    run: KeyRun,
    keep: &dyn Fn(&EntryKey, NodeId) -> bool,
) -> io::Result<KeyRuns> {
    let mut runs: Vec<Arc<KeyRun>> = runs.as_ref().clone();
    runs.push(Arc::new(run));
    while runs.len() >= 2 {
        let n = runs.len();
        if runs[n - 2].entries() > 2 * runs[n - 1].entries() {
            break;
        }
        let merged = KeyRun::merge(spill, &runs[n - 2..], keep)?;
        runs.truncate(n - 2);
        runs.push(Arc::new(merged));
    }
    Ok(Arc::new(runs))
}
