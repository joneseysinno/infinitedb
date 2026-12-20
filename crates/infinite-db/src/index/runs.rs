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

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeSet, BinaryHeap};
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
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
    /// Rows a partition keeps in memory before writing a run.
    pub(crate) rows: usize,
}

impl Spill {
    /// Clear `root`'s scratch folder (runs from an earlier open are never
    /// read again) and make a fresh one.
    pub(crate) fn create(root: &Path, rows: usize) -> io::Result<Self> {
        let base = root.join(RUNS_DIR);
        if base.exists() {
            fs::remove_dir_all(&base)?;
        }
        fs::create_dir_all(&base)?;
        Ok(Self {
            dir: base,
            next: AtomicU64::new(0),
            rows: rows.max(FENCE),
        })
    }

    fn next_path(&self) -> PathBuf {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        self.dir.join(format!("run-{n:08}.idx"))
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
    path: PathBuf,
    file: Option<File>,
    rows: u64,
    /// Kinds in this run, sorted; a row stores its index here.
    kinds: Vec<Kind>,
    /// First node of every [`FENCE`] rows.
    fences: Vec<NodeId>,
}

impl std::fmt::Debug for Run {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Run")
            .field("path", &self.path)
            .field("rows", &self.rows)
            .finish()
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        // Close before removing: Windows cannot delete an open file.
        drop(self.file.take());
        let _ = fs::remove_file(&self.path);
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

fn polarity_byte(polarity: Polarity) -> u8 {
    match polarity {
        Polarity::Tail => 0,
        Polarity::Head => 1,
        Polarity::Neutral => 2,
    }
}

fn polarity_of(byte: u8) -> Polarity {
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
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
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
    path: PathBuf,
    out: BufWriter<File>,
    kinds: Vec<Kind>,
    fences: Vec<NodeId>,
    rows: u64,
    buf: Vec<u8>,
}

impl RunWriter {
    fn new(path: PathBuf, kinds: Vec<Kind>) -> io::Result<Self> {
        let file = File::create(&path)?;
        Ok(Self {
            path,
            out: BufWriter::with_capacity(1 << 20, file),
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
        self.out.write_all(&self.buf)?;
        self.rows += 1;
        Ok(())
    }

    fn finish(self) -> io::Result<Run> {
        let file = self.out.into_inner().map_err(|err| err.into_error())?;
        // Reopen for reading; the writer handle closes here. Runs are
        // scratch, so no fsync: a crash discards the folder.
        drop(file);
        let file = File::open(&self.path)?;
        Ok(Run {
            path: self.path,
            file: Some(file),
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
        let mut writer = RunWriter::new(spill.next_path(), kinds)?;
        for row in rows {
            writer.push(row)?;
        }
        writer.finish()
    }

    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    fn file(&self) -> &File {
        self.file.as_ref().expect("a live run keeps its file")
    }

    fn read_rows(&self, from: u64, to: u64) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; ((to - from) as usize) * ROW_BYTES];
        read_exact_at(self.file(), &mut buf, from * ROW_BYTES as u64)?;
        Ok(buf)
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
        // A run is written by this process and never changes, so a failed
        // read means the scratch folder was disturbed under us.
        let bytes = self
            .read_rows(from, to)
            .unwrap_or_else(|err| panic!("index run {} unreadable: {err}", self.path.display()));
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
        let mut writer = RunWriter::new(spill.next_path(), kinds)?;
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
        let bytes = self.run.read_rows(self.at, to)?;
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
