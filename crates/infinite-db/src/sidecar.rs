//! Catalogue files: a sealed block's index rows, saved beside it (D-050-88).
//!
//! A block never changes, so rows made from it never go stale. A catalogue
//! names the blocks it covers by number and checksum; one whose blocks are
//! not those is ignored. It is derived data: a catalogue that is missing,
//! damaged or of another block is made again from the block, and losing one
//! loses nothing.
//!
//! The file is a list of pieces. Each is written once, read whole and alone,
//! and has its own checksum:
//!
//! ```text
//! magic | table pages … | table indexes … | filter | summary | footer
//! ```
//!
//! The footer finds the summary, which names every other piece but the pages;
//! a table's index names its pages. So an open reads two small pieces however
//! many rows there are, and a lookup reads one page of rows.
//!
//! A table holds rows of `(key, value)` bytes in key order. All of a table's
//! keys must sort as bytes the way its reader wants them, so numbers in keys
//! are big-endian.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use crate::claim::Claim;
use crate::hlc::{HlcStamp, SessionId};
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::index::runs::read_exact_at;
use crate::kind::Kind;
use crate::shard_view::RevisionMeta;
use crate::tags::TagSet;

const MAGIC: &[u8; 8] = b"IDB_CAT1";
/// Bytes of rows a page aims for before compression.
const PAGE_BYTES: usize = 16 * 1024;
/// The largest piece accepted once decompressed. A length past it is damage,
/// refused before anything is allocated.
const MAX_RAW: usize = 1 << 30;
/// Where the summary is, its checksum, and the magic again.
const FOOTER_BYTES: usize = PIECE_BYTES + 8;
/// A piece written down: offset, length, decompressed length, checksum.
const PIECE_BYTES: usize = 8 + 4 + 4 + 16;

/// The revisions of the blocks, by id and revision. See [`revision_row`].
pub const REVISIONS: u8 = 1;

/// A block as a catalogue names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoveredBlock {
    pub local: u64,
    /// The checksum at the end of the block's file.
    pub sum: [u8; 32],
    pub claims: u64,
}

/// What an open needs of the blocks a catalogue covers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Summary {
    pub shard: u16,
    /// By block number.
    pub blocks: Vec<CoveredBlock>,
    /// The oldest and newest revision in them.
    pub span: Option<(RevisionId, RevisionId)>,
    /// The newest revision of each session in them.
    pub newest: BTreeMap<u32, RevisionId>,
}

impl Summary {
    /// Count a revision of `session` in.
    pub fn note(&mut self, session: SessionId, revision: RevisionId) {
        let (oldest, newest) = self.span.unwrap_or((revision, revision));
        self.span = Some((oldest.min(revision), newest.max(revision)));
        let held = self.newest.entry(session.0).or_insert(revision);
        *held = revision.max(*held);
    }

    fn join(&mut self, other: &Summary) {
        self.blocks.extend(&other.blocks);
        for (session, revision) in &other.newest {
            self.note(SessionId(*session), *revision);
        }
        // The newest of a session need not be the oldest of the block.
        if let (Some(mine), Some(other)) = (&mut self.span, other.span) {
            mine.0 = mine.0.min(other.0);
        }
    }
}

fn damaged(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("catalogue: {what}"))
}

/// Bytes written on their own at a place in the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct Piece {
    offset: u64,
    len: u32,
    /// Its length once decompressed.
    raw_len: u32,
    sum: [u8; 16],
}

impl Piece {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.len.to_le_bytes());
        out.extend_from_slice(&self.raw_len.to_le_bytes());
        out.extend_from_slice(&self.sum);
    }

    fn decode(from: &mut Reader<'_>) -> io::Result<Self> {
        Ok(Self {
            offset: from.u64()?,
            len: from.u32()?,
            raw_len: from.u32()?,
            sum: from.array()?,
        })
    }
}

fn sum_of(bytes: &[u8]) -> [u8; 16] {
    let mut sum = [0; 16];
    sum.copy_from_slice(&blake3::hash(bytes).as_bytes()[..16]);
    sum
}

/// Bounds-checked reads over a piece.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let (out, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| damaged("a piece ends early"))?;
        self.0 = rest;
        Ok(out)
    }

    fn array<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("the length asked for"))
    }

    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn revision(&mut self) -> io::Result<RevisionId> {
        Ok(revision_from(self.array()?))
    }

    /// Bytes with their length before them.
    fn bytes(&mut self) -> io::Result<&'a [u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }

    fn end(&self) -> io::Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(damaged("a piece has bytes left over"))
        }
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("a row is far below 4 GiB");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
}

/// A revision in 16 bytes that sort as revisions do.
fn revision_bytes(revision: RevisionId) -> [u8; 16] {
    revision.stamp().pack().to_be_bytes()
}

fn revision_from(bytes: [u8; 16]) -> RevisionId {
    RevisionId::from_stamp(HlcStamp::unpack(u128::from_be_bytes(bytes)))
}

// ---------------------------------------------------------------------------
// The file. Every byte is written by `Pieces` and read by `Source`.
// ---------------------------------------------------------------------------

/// Writes pieces one after another to a file that takes its name when done.
struct Pieces {
    path: PathBuf,
    tmp: PathBuf,
    out: BufWriter<File>,
    at: u64,
}

impl Pieces {
    fn create(path: &Path) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            crate::fsio::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("cat.tmp");
        let mut out = BufWriter::with_capacity(1 << 20, File::create(&tmp)?);
        out.write_all(MAGIC)?;
        Ok(Self {
            path: path.to_path_buf(),
            tmp,
            out,
            at: MAGIC.len() as u64,
        })
    }

    fn put(&mut self, raw: &[u8]) -> io::Result<Piece> {
        if raw.len() > MAX_RAW {
            return Err(damaged("a piece is too large to write"));
        }
        let packed = lz4_flex::block::compress(raw);
        let piece = Piece {
            offset: self.at,
            len: packed.len() as u32,
            raw_len: raw.len() as u32,
            sum: sum_of(&packed),
        };
        self.out.write_all(&packed)?;
        self.at += packed.len() as u64;
        Ok(piece)
    }

    /// End the file and make it durable under its name.
    fn finish(mut self, summary: Piece) -> io::Result<()> {
        let mut footer = Vec::with_capacity(FOOTER_BYTES);
        summary.encode(&mut footer);
        footer.extend_from_slice(MAGIC);
        self.out.write_all(&footer)?;
        self.out.flush()?;
        self.out.get_ref().sync_all()?;
        fs::rename(&self.tmp, &self.path)?;
        crate::fsio::sync_parent(&self.path)
    }
}

/// Reads pieces of a finished file.
#[derive(Debug)]
struct Source {
    file: File,
    len: u64,
}

impl Source {
    /// The file, and the piece its footer names.
    fn open(path: &Path) -> io::Result<(Self, Piece)> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let Some(at) = len.checked_sub(FOOTER_BYTES as u64) else {
            return Err(damaged("the file is too short"));
        };
        let mut footer = [0; FOOTER_BYTES];
        read_exact_at(&file, &mut footer, at)?;
        let mut footer = Reader(&footer);
        let summary = Piece::decode(&mut footer)?;
        if footer.0 != MAGIC {
            return Err(damaged("the footer is not one"));
        }
        Ok((Self { file, len }, summary))
    }

    fn get(&self, piece: &Piece) -> io::Result<Vec<u8>> {
        let end = piece.offset.checked_add(u64::from(piece.len));
        if end.is_none_or(|end| end > self.len) || piece.raw_len as usize > MAX_RAW {
            return Err(damaged("a piece lies outside the file"));
        }
        let mut packed = vec![0; piece.len as usize];
        read_exact_at(&self.file, &mut packed, piece.offset)?;
        if sum_of(&packed) != piece.sum {
            return Err(damaged("a piece does not match its checksum"));
        }
        let mut raw = vec![0; piece.raw_len as usize];
        match lz4_flex::block::decompress_into(&packed, &mut raw) {
            Ok(n) if n == raw.len() => Ok(raw),
            _ => Err(damaged("a piece does not decompress")),
        }
    }
}

// ---------------------------------------------------------------------------
// Tables
// ---------------------------------------------------------------------------

/// A row of a table.
pub type TableRow = (Vec<u8>, Vec<u8>);

#[derive(Debug, Clone, Default)]
struct TableMeta {
    index: Piece,
    rows: u64,
}

#[derive(Debug)]
struct Page {
    first: Vec<u8>,
    piece: Piece,
}

fn decode_index(bytes: &[u8]) -> io::Result<Vec<Page>> {
    let mut from = Reader(bytes);
    let mut pages: Vec<Page> = Vec::new();
    while !from.0.is_empty() {
        let first = from.bytes()?.to_vec();
        if pages.last().is_some_and(|last| last.first >= first) {
            return Err(damaged("a table's pages are out of order"));
        }
        let piece = Piece::decode(&mut from)?;
        pages.push(Page { first, piece });
    }
    Ok(pages)
}

fn decode_rows(bytes: &[u8]) -> io::Result<Vec<TableRow>> {
    let mut from = Reader(bytes);
    let mut rows = Vec::new();
    while !from.0.is_empty() {
        rows.push((from.bytes()?.to_vec(), from.bytes()?.to_vec()));
    }
    Ok(rows)
}

/// The rows of one table, whose pages follow each other in the file.
struct TableWriter {
    table: u8,
    page: Vec<u8>,
    /// The key of the page's first row.
    first: Vec<u8>,
    last: Option<Vec<u8>>,
    index: Vec<u8>,
    rows: u64,
}

impl TableWriter {
    fn new(table: u8) -> Self {
        Self {
            table,
            page: Vec::with_capacity(PAGE_BYTES * 2),
            first: Vec::new(),
            last: None,
            index: Vec::new(),
            rows: 0,
        }
    }

    fn push(&mut self, out: &mut Pieces, key: &[u8], value: &[u8]) -> io::Result<()> {
        if self.last.as_deref().is_some_and(|last| last >= key) {
            return Err(damaged("rows were given out of order"));
        }
        if self.page.is_empty() {
            self.first = key.to_vec();
        }
        put_bytes(&mut self.page, key);
        put_bytes(&mut self.page, value);
        self.last = Some(key.to_vec());
        self.rows += 1;
        if self.page.len() >= PAGE_BYTES {
            self.end_page(out)?;
        }
        Ok(())
    }

    fn end_page(&mut self, out: &mut Pieces) -> io::Result<()> {
        if !self.page.is_empty() {
            put_bytes(&mut self.index, &self.first);
            out.put(&self.page)?.encode(&mut self.index);
            self.page.clear();
        }
        Ok(())
    }
}

/// Writes a catalogue. Tables come one after another, each in key order.
pub struct Builder {
    out: Pieces,
    table: Option<TableWriter>,
    done: BTreeMap<u8, TableMeta>,
    filter: Filter,
}

impl Builder {
    /// A catalogue at `path` whose filter fits `ids` ids.
    pub fn create(path: &Path, ids: u64) -> io::Result<Self> {
        Ok(Self {
            out: Pieces::create(path)?,
            table: None,
            done: BTreeMap::new(),
            filter: Filter::with_room(ids),
        })
    }

    /// Say that the blocks hold a revision of `id`.
    pub fn note_id(&mut self, id: NodeId) {
        self.filter.insert(id);
    }

    /// Add a row. A table is ended by a row of another.
    pub fn push(&mut self, table: u8, key: &[u8], value: &[u8]) -> io::Result<()> {
        if self.table.as_ref().is_none_or(|open| open.table != table) {
            self.end_table()?;
            if self.done.contains_key(&table) {
                return Err(damaged("a table was written twice"));
            }
            self.table = Some(TableWriter::new(table));
        }
        let open = self.table.as_mut().expect("opened above");
        open.push(&mut self.out, key, value)
    }

    fn end_table(&mut self) -> io::Result<()> {
        if let Some(mut table) = self.table.take() {
            table.end_page(&mut self.out)?;
            let index = self.out.put(&table.index)?;
            let rows = table.rows;
            self.done.insert(table.table, TableMeta { index, rows });
        }
        Ok(())
    }

    /// Write what is left and make the file durable.
    pub fn finish(mut self, summary: &Summary) -> io::Result<()> {
        self.end_table()?;
        let filter = self.out.put(&self.filter.bits)?;
        let mut body = Vec::new();
        body.extend_from_slice(&summary.shard.to_le_bytes());
        body.extend_from_slice(&(summary.blocks.len() as u32).to_le_bytes());
        for block in &summary.blocks {
            body.extend_from_slice(&block.local.to_le_bytes());
            body.extend_from_slice(&block.sum);
            body.extend_from_slice(&block.claims.to_le_bytes());
        }
        body.push(u8::from(summary.span.is_some()));
        if let Some((oldest, newest)) = summary.span {
            body.extend_from_slice(&revision_bytes(oldest));
            body.extend_from_slice(&revision_bytes(newest));
        }
        body.extend_from_slice(&(summary.newest.len() as u32).to_le_bytes());
        for (session, revision) in &summary.newest {
            body.extend_from_slice(&session.to_le_bytes());
            body.extend_from_slice(&revision_bytes(*revision));
        }
        filter.encode(&mut body);
        body.push(self.done.len() as u8);
        for (table, meta) in &self.done {
            body.push(*table);
            meta.index.encode(&mut body);
            body.extend_from_slice(&meta.rows.to_le_bytes());
        }
        let summary = self.out.put(&body)?;
        self.out.finish(summary)
    }
}

fn decode_summary(body: &[u8]) -> io::Result<(Summary, Piece, BTreeMap<u8, TableMeta>)> {
    let mut from = Reader(body);
    let mut summary = Summary {
        shard: from.u16()?,
        ..Summary::default()
    };
    for _ in 0..from.u32()? {
        summary.blocks.push(CoveredBlock {
            local: from.u64()?,
            sum: from.array()?,
            claims: from.u64()?,
        });
    }
    if from.u8()? != 0 {
        summary.span = Some((from.revision()?, from.revision()?));
    }
    for _ in 0..from.u32()? {
        summary.newest.insert(from.u32()?, from.revision()?);
    }
    let filter = Piece::decode(&mut from)?;
    let mut tables = BTreeMap::new();
    for _ in 0..from.u8()? {
        let table = from.u8()?;
        let index = Piece::decode(&mut from)?;
        let rows = from.u64()?;
        tables.insert(table, TableMeta { index, rows });
    }
    from.end()?;
    Ok((summary, filter, tables))
}

/// An open catalogue. Its table indexes and filter are read when first
/// needed, and then kept.
#[derive(Debug)]
pub struct Catalogue {
    path: PathBuf,
    source: Source,
    summary: Summary,
    filter_at: Piece,
    filter: OnceLock<Filter>,
    tables: BTreeMap<u8, (TableMeta, OnceLock<Vec<Page>>)>,
}

impl Catalogue {
    /// Read the summary of the catalogue at `path`, and nothing else.
    pub fn open(path: &Path) -> io::Result<Self> {
        let (source, at) = Source::open(path)?;
        let (summary, filter_at, tables) = decode_summary(&source.get(&at)?)?;
        let tables = tables.into_iter();
        Ok(Self {
            path: path.to_path_buf(),
            source,
            summary,
            filter_at,
            filter: OnceLock::new(),
            tables: tables
                .map(|(table, meta)| (table, (meta, OnceLock::new())))
                .collect(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn summary(&self) -> &Summary {
        &self.summary
    }

    /// Whether every block it covers is, by number and checksum, one that
    /// `sum_of_block` knows.
    pub fn covers(&self, sum_of_block: impl Fn(u64) -> Option<[u8; 32]>) -> bool {
        let mut blocks = self.summary.blocks.iter();
        blocks.all(|block| sum_of_block(block.local) == Some(block.sum))
    }

    /// Rows of `table`.
    pub fn rows(&self, table: u8) -> u64 {
        self.tables.get(&table).map_or(0, |(meta, _)| meta.rows)
    }

    /// False when no block it covers has a revision of `id`. True for those
    /// that have one, and for about one in a hundred others.
    pub fn may_hold(&self, id: NodeId) -> io::Result<bool> {
        let filter = match self.filter.get() {
            Some(filter) => filter,
            None => {
                let bits = self.source.get(&self.filter_at)?;
                self.filter.get_or_init(|| Filter { bits })
            }
        };
        Ok(filter.may_hold(id))
    }

    fn pages(&self, table: u8) -> io::Result<&[Page]> {
        let Some((meta, pages)) = self.tables.get(&table) else {
            return Ok(&[]);
        };
        if let Some(pages) = pages.get() {
            return Ok(pages);
        }
        let found = decode_index(&self.source.get(&meta.index)?)?;
        Ok(pages.get_or_init(|| found))
    }

    /// The rows of `table` whose keys begin with `prefix`, in key order.
    pub fn with_prefix(&self, table: u8, prefix: &[u8]) -> io::Result<Vec<TableRow>> {
        let pages = self.pages(table)?;
        let from = pages
            .partition_point(|page| page.first.as_slice() < prefix)
            .saturating_sub(1);
        let mut out = Vec::new();
        for page in &pages[from..] {
            if page.first.as_slice() > prefix && !page.first.starts_with(prefix) {
                break;
            }
            let rows = decode_rows(&self.source.get(&page.piece)?)?;
            out.extend(rows.into_iter().filter(|(key, _)| key.starts_with(prefix)));
        }
        Ok(out)
    }

    /// Every row of `table`, a page at a time.
    pub fn scan(&self, table: u8) -> io::Result<Scan<'_>> {
        Ok(Scan {
            source: &self.source,
            pages: self.pages(table)?.iter(),
            rows: Vec::new().into_iter(),
        })
    }
}

/// Reads a table front to back.
pub struct Scan<'a> {
    source: &'a Source,
    pages: std::slice::Iter<'a, Page>,
    rows: std::vec::IntoIter<TableRow>,
}

impl Scan<'_> {
    fn load(&mut self) -> io::Result<Option<TableRow>> {
        loop {
            if let Some(row) = self.rows.next() {
                return Ok(Some(row));
            }
            let Some(page) = self.pages.next() else {
                return Ok(None);
            };
            self.rows = decode_rows(&self.source.get(&page.piece)?)?.into_iter();
        }
    }
}

impl Iterator for Scan<'_> {
    type Item = io::Result<TableRow>;

    fn next(&mut self) -> Option<Self::Item> {
        self.load().transpose()
    }
}

/// Write one catalogue at `path` that covers what `parts` cover. They must be
/// of one shard and share no block. A row two of them have is kept once. It
/// holds a page of each part at a time, and the filter.
pub fn merge(path: &Path, parts: &[&Catalogue]) -> io::Result<()> {
    let mut summary = Summary::default();
    for part in parts {
        summary.shard = part.summary.shard;
        summary.join(&part.summary);
    }
    summary.blocks.sort_by_key(|block| block.local);
    let ids = parts.iter().map(|part| part.rows(REVISIONS)).sum();
    let mut out = Builder::create(path, ids)?;
    let mut tables: Vec<u8> = parts
        .iter()
        .flat_map(|part| part.tables.keys())
        .copied()
        .collect();
    tables.sort_unstable();
    tables.dedup();
    for table in tables {
        let mut scans = Vec::with_capacity(parts.len());
        let mut heads = BinaryHeap::new();
        for (at, part) in parts.iter().enumerate() {
            let mut scan = part.scan(table)?;
            if let Some((key, value)) = scan.load()? {
                heads.push(Reverse((key, at, value)));
            }
            scans.push(scan);
        }
        let mut last: Option<Vec<u8>> = None;
        while let Some(Reverse((key, at, value))) = heads.pop() {
            if last.as_ref() != Some(&key) {
                if table == REVISIONS {
                    out.note_id(revision_id(&key)?);
                }
                out.push(table, &key, &value)?;
                last = Some(key);
            }
            if let Some((key, value)) = scans[at].load()? {
                heads.push(Reverse((key, at, value)));
            }
        }
    }
    out.finish(&summary)
}

// ---------------------------------------------------------------------------
// The filter
// ---------------------------------------------------------------------------

/// Says of an id that it is certainly not there, or that it may be: 10 bits
/// an id, all in one 64-byte line, wrong about once in a hundred.
#[derive(Debug)]
struct Filter {
    bits: Vec<u8>,
}

const LINE: usize = 64;
const PROBES: u32 = 6;

impl Filter {
    fn with_room(ids: u64) -> Self {
        let lines = (ids * 10).div_ceil(LINE as u64 * 8).max(1) as usize;
        Self {
            bits: vec![0; lines * LINE],
        }
    }

    /// The line `id` is in, and a hash to choose its bits from.
    fn place(&self, id: NodeId) -> (usize, u64) {
        let raw = id.raw();
        let mut hash = (raw as u64) ^ ((raw >> 64) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for multiplier in [0xBF58_476D_1CE4_E5B9, 0x94D0_49BB_1331_11EB] {
            hash = (hash ^ (hash >> 30)).wrapping_mul(multiplier);
        }
        hash ^= hash >> 31;
        let lines = (self.bits.len() / LINE) as u64;
        let line = (u128::from(hash) * u128::from(lines)) >> 64;
        // The line used the high bits: mix again for the rest.
        let rest = (hash ^ (hash >> 32)).wrapping_mul(0xD6E8_FEB8_6659_FD93);
        (line as usize * LINE, rest)
    }

    fn probes(hash: u64) -> impl Iterator<Item = (usize, u8)> {
        (0..PROBES).map(move |n| {
            let bit = (hash >> (n * 9 + 10)) as usize % (LINE * 8);
            (bit / 8, 1 << (bit % 8))
        })
    }

    fn insert(&mut self, id: NodeId) {
        let (line, hash) = self.place(id);
        for (byte, bit) in Self::probes(hash) {
            self.bits[line + byte] |= bit;
        }
    }

    fn may_hold(&self, id: NodeId) -> bool {
        let (line, hash) = self.place(id);
        Self::probes(hash).all(|(byte, bit)| {
            self.bits
                .get(line + byte)
                // Of a filter that cannot be right, believe nothing.
                .is_none_or(|held| held & bit != 0)
        })
    }
}

// ---------------------------------------------------------------------------
// Revision rows
// ---------------------------------------------------------------------------

/// The row of a revision: its key is the id and the revision, its value what
/// [`RevisionMeta`] says besides.
pub fn revision_row(id: NodeId, meta: &RevisionMeta) -> TableRow {
    let mut key = Vec::with_capacity(32);
    key.extend_from_slice(&id.raw().to_be_bytes());
    key.extend_from_slice(&revision_bytes(meta.revision()));
    let kind = meta.kind.as_str().as_bytes();
    let mut value = Vec::with_capacity(28 + kind.len());
    value.push(u8::from(meta.tombstone()));
    value.extend_from_slice(&meta.session().0.to_le_bytes());
    value.extend_from_slice(&meta.scope.0.to_le_bytes());
    value.extend_from_slice(&meta.block.to_le_bytes());
    put_bytes(&mut value, kind);
    value.extend_from_slice(&meta.tags.encode());
    (key, value)
}

fn revision_id(key: &[u8]) -> io::Result<NodeId> {
    Ok(NodeId::from_raw(u128::from_be_bytes(Reader(key).array()?)))
}

fn decode_revision((key, value): &TableRow) -> io::Result<(NodeId, RevisionMeta)> {
    let id = revision_id(key)?;
    let mut from = Reader(&key[16..]);
    let revision = from.revision()?;
    from.end()?;
    let mut from = Reader(value);
    let tombstone = from.u8()? != 0;
    let session = SessionId(from.u32()?);
    let scope = SpaceId(from.u64()?);
    let block = from.u64()?;
    let kind = std::str::from_utf8(from.bytes()?).map_err(|_| damaged("a kind is not text"))?;
    let (tags, used) = TagSet::decode(from.0).map_err(|_| damaged("a row's tags"))?;
    from.take(used)?;
    from.end()?;
    let kind = Kind::new(kind);
    let meta = RevisionMeta::from_parts(revision, session, tombstone, scope, kind, block, tags);
    Ok((id, meta))
}

impl Catalogue {
    /// Every revision of `id` in the blocks it covers, oldest first.
    pub fn revisions_of(&self, id: NodeId) -> io::Result<Vec<RevisionMeta>> {
        if !self.may_hold(id)? {
            return Ok(Vec::new());
        }
        let rows = self.with_prefix(REVISIONS, &id.raw().to_be_bytes())?;
        rows.iter().map(|row| Ok(decode_revision(row)?.1)).collect()
    }

    /// Every revision row, by id, then revision.
    pub fn revisions(
        &self,
    ) -> io::Result<impl Iterator<Item = io::Result<(NodeId, RevisionMeta)>>> {
        let rows = self.scan(REVISIONS)?;
        Ok(rows.map(|row| decode_revision(&row?)))
    }
}

/// The revision rows of block `local`, which holds `claims`.
pub fn rows_of(claims: &[Claim], local: u64) -> Vec<(NodeId, RevisionMeta)> {
    claims
        .iter()
        .map(|claim| (claim.id(), RevisionMeta::from_claim(claim, local)))
        .collect()
}

/// Write the catalogue of one block, given its revision rows. A revision
/// given twice is written once.
pub fn write_for_block(
    path: &Path,
    shard: u16,
    block: CoveredBlock,
    rows: &[(NodeId, RevisionMeta)],
) -> io::Result<()> {
    let mut summary = Summary {
        shard,
        blocks: vec![block],
        ..Summary::default()
    };
    let mut out = Builder::create(path, rows.len() as u64)?;
    let mut order: Vec<&(NodeId, RevisionMeta)> = rows.iter().collect();
    order.sort_by_key(|(id, meta)| (*id, meta.revision()));
    order.dedup_by_key(|(id, meta)| (*id, meta.revision()));
    for (id, meta) in order {
        summary.note(meta.session(), meta.revision());
        out.note_id(*id);
        let (key, value) = revision_row(*id, meta);
        out.push(REVISIONS, &key, &value)?;
    }
    out.finish(&summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tags::TagId;

    fn meta(revision: u64, block: u64) -> RevisionMeta {
        let mut tags = TagSet::new();
        for tag in 0..revision % 4 {
            tags.insert(TagId(tag as u32 * 9), revision * tag);
        }
        RevisionMeta::from_parts(
            RevisionId::from_stamp(HlcStamp {
                physical_ms: revision / 3,
                logical: (revision % 3) as u16,
                session: revision as u32 % 5,
                sequence: revision as u32,
            }),
            SessionId(revision as u32 % 5),
            revision % 7 == 0,
            SpaceId(revision % 2),
            Kind::new(["flow", "link", "é"][revision as usize % 3]),
            block,
            tags,
        )
    }

    /// Block `local`: 3,000 revisions of ids that other blocks have too.
    fn rows(local: u64) -> Vec<(NodeId, RevisionMeta)> {
        (0..3_000)
            .map(|n| {
                let id = u128::from(n * 7919 % 2_000) << 70 | u128::from(n % 3);
                (NodeId::from_raw(id), meta(local * 3_000 + n, local))
            })
            .collect()
    }

    fn covered(local: u64) -> CoveredBlock {
        CoveredBlock {
            local,
            sum: [local as u8; 32],
            claims: 3_000,
        }
    }

    fn model<'a>(
        rows: impl IntoIterator<Item = &'a (NodeId, RevisionMeta)>,
    ) -> BTreeMap<(NodeId, RevisionId), RevisionMeta> {
        rows.into_iter()
            .map(|(id, meta)| ((*id, meta.revision()), meta.clone()))
            .collect()
    }

    fn check(got: &Catalogue, want: &BTreeMap<(NodeId, RevisionId), RevisionMeta>) {
        let all: Vec<_> = got.revisions().unwrap().map(Result::unwrap).collect();
        let wanted: Vec<_> = want
            .iter()
            .map(|((id, _), row)| (*id, row.clone()))
            .collect();
        assert_eq!(all, wanted);
        let revisions = || want.keys().map(|key| key.1);
        let span = (revisions().min().unwrap(), revisions().max().unwrap());
        assert_eq!(got.summary().span, Some(span));
        for (session, newest) in &got.summary().newest {
            let own = want.values().filter(|row| row.session().0 == *session);
            assert_eq!(own.map(RevisionMeta::revision).max(), Some(*newest));
        }
        let ids: std::collections::BTreeSet<NodeId> = want.keys().map(|key| key.0).collect();
        let mut wrong = 0;
        for id in ids.iter().step_by(17) {
            let own = want.range((*id, RevisionId::ZERO)..);
            let own: Vec<_> = own
                .take_while(|(key, _)| key.0 == *id)
                .map(|(_, row)| row.clone())
                .collect();
            assert_eq!(got.revisions_of(*id).unwrap(), own);
        }
        for n in 0..10_000u128 {
            let id = NodeId::from_raw(n << 40 | 5);
            assert!(got.revisions_of(id).unwrap().is_empty());
            wrong += usize::from(got.may_hold(id).unwrap());
        }
        assert!(wrong < 300, "the filter was wrong {wrong} times in 10,000");
    }

    #[test]
    fn a_catalogue_answers_as_its_rows_do_alone_and_merged() {
        let dir = tempfile::tempdir().unwrap();
        let mut parts = Vec::new();
        for local in 1..=4 {
            let path = dir.path().join(format!("{local}.cat"));
            write_for_block(&path, 6, covered(local), &rows(local)).unwrap();
            let part = Catalogue::open(&path).unwrap();
            check(&part, &model(&rows(local)));
            parts.push(part);
        }
        let path = dir.path().join("1-4.cat");
        merge(&path, &parts.iter().collect::<Vec<_>>()).unwrap();
        let all: Vec<_> = (1..=4).flat_map(rows).collect();
        let merged = Catalogue::open(&path).unwrap();
        check(&merged, &model(&all));
        assert_eq!(merged.summary().shard, 6);
        assert!(merged.covers(|local| Some([local as u8; 32])));
        assert!(!merged.covers(|local| (local != 3).then_some([local as u8; 32])));
        assert!(!merged.covers(|_| Some([1; 32])), "a block that changed");
        let files = fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(files, 5, "no temporary file is left");
    }

    #[test]
    fn an_empty_catalogue_opens() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("0.cat");
        write_for_block(&path, 0, covered(1), &[]).unwrap();
        let got = Catalogue::open(&path).unwrap();
        assert_eq!(got.revisions().unwrap().count(), 0);
        assert!(got.revisions_of(NodeId::from_raw(1)).unwrap().is_empty());
        assert_eq!(got.summary().span, None);
    }

    #[test]
    fn a_revision_given_twice_is_written_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.cat");
        let twice = [rows(1), rows(1)].concat();
        write_for_block(&path, 0, covered(1), &twice).unwrap();
        check(&Catalogue::open(&path).unwrap(), &model(&rows(1)));
    }

    #[test]
    fn damage_is_an_error_and_never_an_answer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.cat");
        write_for_block(&path, 0, covered(1), &rows(1)).unwrap();
        let good = fs::read(&path).unwrap();
        let want: Vec<_> = Catalogue::open(&path)
            .unwrap()
            .revisions()
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let read = |bytes: &[u8]| -> io::Result<Vec<_>> {
            fs::write(&path, bytes).unwrap();
            let got = Catalogue::open(&path)?;
            got.may_hold(want[0].0)?;
            got.revisions()?.collect()
        };
        // Any byte but the magic at the start, which nothing reads.
        let step = good.len() / 400;
        for at in (MAGIC.len()..good.len()).step_by(step.max(1)) {
            let mut bad = good.clone();
            bad[at] ^= 1 << (at % 8);
            assert!(read(&bad).is_err(), "a flip at {at} of {}", good.len());
            assert!(read(&good[..at]).is_err(), "cut at {at}");
        }
        assert_eq!(read(&good).unwrap(), want);
    }

    #[test]
    fn revision_bytes_sort_as_revisions() {
        let mut revisions: Vec<RevisionId> =
            (0..500).map(|n| meta(n * 37 % 501, 0).revision()).collect();
        revisions.extend((0..50).map(RevisionId::legacy));
        let mut bytes: Vec<[u8; 16]> = revisions.iter().map(|r| revision_bytes(*r)).collect();
        revisions.sort();
        bytes.sort_unstable();
        let back: Vec<RevisionId> = bytes.into_iter().map(revision_from).collect();
        assert_eq!(back, revisions);
    }
}
