//! Catalogue files: a sealed block's index rows, saved beside it (D-050-88).
//!
//! A block never changes, so rows made from it never go stale. A catalogue
//! names its block by number, length and checksum; one whose block is another
//! is ignored. It is derived data: a catalogue that is missing, damaged or of
//! another block is made again from the block, and losing one loses nothing.
//!
//! The file is a list of pieces. Each is written once, read whole and alone,
//! and has its own check:
//!
//! ```text
//! start | table pages … | table indexes … | blobs … | summary | footer
//! ```
//!
//! The footer finds the summary, which names every other piece but the pages;
//! a table's index names its pages. So an open reads a few small pieces
//! however many rows there are, and a lookup reads one page of rows. In an
//! encrypted database the file starts with a sealed file's header and each
//! piece is sealed (D-050-91).
//!
//! A table holds rows of `(key, value)` bytes in key order. All of a table's
//! keys must sort as bytes the way its reader wants them, so numbers in keys
//! are big-endian. What the tables mean is in [`crate::saved`].

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use arc_swap::ArcSwapOption;

use crate::hlc::{HlcStamp, SessionId};
use crate::ids::{NodeId, RevisionId};
use crate::index::runs::read_exact_at;
use crate::sealed::{self, FileCipher, FileKind, HEADER, PIECE_EXTRA, Root};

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

/// The block a catalogue is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Covered {
    pub shard: u16,
    pub local: u64,
    /// Bytes in its file, and what tells it from any other file.
    pub len: u64,
    pub sum: [u8; 32],
    pub claims: u64,
}

/// What an open needs of a block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Summary {
    pub block: Covered,
    /// The oldest and newest revision in it.
    pub span: Option<(RevisionId, RevisionId)>,
    /// The newest revision of each session in it.
    pub newest: BTreeMap<u32, RevisionId>,
}

impl Summary {
    pub fn new(block: Covered) -> Self {
        Self {
            block,
            span: None,
            newest: BTreeMap::new(),
        }
    }

    /// Count a revision of `session` in.
    pub fn note(&mut self, session: SessionId, revision: RevisionId) {
        let (oldest, newest) = self.span.unwrap_or((revision, revision));
        self.span = Some((oldest.min(revision), newest.max(revision)));
        let held = self.newest.entry(session.0).or_insert(revision);
        *held = revision.max(*held);
    }
}

pub(crate) fn damaged(what: &str) -> io::Error {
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
pub(crate) struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    pub fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let (out, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| damaged("a piece ends early"))?;
        self.0 = rest;
        Ok(out)
    }

    pub fn array<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("the length asked for"))
    }

    pub fn u8(&mut self) -> io::Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    pub fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    pub fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    pub fn revision(&mut self) -> io::Result<RevisionId> {
        Ok(revision_from(self.array()?))
    }

    /// Bytes with their length before them.
    pub fn bytes(&mut self) -> io::Result<&'a [u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }

    pub fn end(&self) -> io::Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(damaged("a piece has bytes left over"))
        }
    }
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("a row is far below 4 GiB");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
}

/// A revision in 16 bytes that sort as revisions do.
pub(crate) fn revision_bytes(revision: RevisionId) -> [u8; 16] {
    revision.stamp().pack().to_be_bytes()
}

pub(crate) fn revision_from(bytes: [u8; 16]) -> RevisionId {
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
    cipher: Option<FileCipher>,
}

impl Pieces {
    fn create(root: &(impl Root + ?Sized), path: &Path) -> io::Result<Self> {
        let sealed = sealed::start(root, path, FileKind::Catalogue)?;
        let tmp = path.with_extension("cat.tmp");
        let mut out = BufWriter::with_capacity(1 << 18, File::create(&tmp)?);
        let (at, cipher) = match sealed {
            Some((header, cipher)) => {
                out.write_all(&header)?;
                (header.len(), Some(cipher))
            }
            None => {
                out.write_all(MAGIC)?;
                (MAGIC.len(), None)
            }
        };
        Ok(Self {
            path: path.to_path_buf(),
            tmp,
            out,
            at: at as u64,
            cipher,
        })
    }

    fn put(&mut self, raw: &[u8]) -> io::Result<Piece> {
        if raw.len() > MAX_RAW {
            return Err(damaged("a piece is too large to write"));
        }
        let mut bytes = lz4_flex::block::compress(raw);
        let mut sum = [0; 16];
        match &self.cipher {
            Some(cipher) => {
                let mut sealed = Vec::with_capacity(bytes.len() + PIECE_EXTRA);
                cipher.seal(self.at, &bytes, &mut sealed)?;
                bytes = sealed;
            }
            None => sum = sum_of(&bytes),
        }
        let piece = Piece {
            offset: self.at,
            len: bytes.len() as u32,
            raw_len: raw.len() as u32,
            sum,
        };
        self.out.write_all(&bytes)?;
        self.at += bytes.len() as u64;
        Ok(piece)
    }

    /// End the file and make it durable under its name.
    fn finish(mut self, summary: Piece) -> io::Result<()> {
        let mut footer = Vec::with_capacity(FOOTER_BYTES + PIECE_EXTRA);
        summary.encode(&mut footer);
        footer.extend_from_slice(MAGIC);
        if let Some(cipher) = &self.cipher {
            let plain = std::mem::take(&mut footer);
            cipher.seal(self.at, &plain, &mut footer)?;
        }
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
    cipher: Option<FileCipher>,
}

impl Source {
    /// The file, and the piece its footer names.
    fn open(root: &(impl Root + ?Sized), path: &Path) -> io::Result<(Self, Piece)> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        if len < (HEADER + FOOTER_BYTES) as u64 {
            return Err(damaged("the file is too short"));
        }
        let mut start = [0; HEADER];
        read_exact_at(&file, &mut start, 0)?;
        let cipher = sealed::cipher(root, path, FileKind::Catalogue, &start)?;
        let extra = if cipher.is_some() { PIECE_EXTRA } else { 0 };
        let Some(at) = len.checked_sub((FOOTER_BYTES + extra) as u64) else {
            return Err(damaged("the file is too short"));
        };
        let mut footer = vec![0; FOOTER_BYTES + extra];
        read_exact_at(&file, &mut footer, at)?;
        if let Some(cipher) = &cipher {
            footer = cipher
                .open(at, &footer)
                .ok_or_else(|| damaged("the footer does not decrypt"))?;
        }
        let mut footer = Reader(&footer);
        let summary = Piece::decode(&mut footer)?;
        if footer.0 != MAGIC {
            return Err(damaged("the footer is not one"));
        }
        Ok((Self { file, len, cipher }, summary))
    }

    fn get(&self, piece: &Piece) -> io::Result<Vec<u8>> {
        let end = piece.offset.checked_add(u64::from(piece.len));
        if end.is_none_or(|end| end > self.len) || piece.raw_len as usize > MAX_RAW {
            return Err(damaged("a piece lies outside the file"));
        }
        let mut packed = vec![0; piece.len as usize];
        read_exact_at(&self.file, &mut packed, piece.offset)?;
        match &self.cipher {
            Some(cipher) => {
                packed = cipher
                    .open(piece.offset, &packed)
                    .ok_or_else(|| damaged("a piece does not decrypt"))?;
            }
            None if sum_of(&packed) != piece.sum => {
                return Err(damaged("a piece does not match its checksum"));
            }
            None => {}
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
pub(crate) type TableRow = (Vec<u8>, Vec<u8>);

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

/// A page of rows, decompressed.
#[derive(Debug)]
struct Rows {
    raw: Vec<u8>,
    /// Where each row starts.
    starts: Vec<u32>,
}

impl Rows {
    fn decode(raw: Vec<u8>) -> io::Result<Self> {
        let mut starts = Vec::new();
        let mut from = Reader(&raw);
        while !from.0.is_empty() {
            starts.push((raw.len() - from.0.len()) as u32);
            from.bytes()?;
            from.bytes()?;
        }
        Ok(Self { raw, starts })
    }

    fn row(&self, at: usize) -> (&[u8], &[u8]) {
        let mut from = Reader(&self.raw[self.starts[at] as usize..]);
        let mut next = || from.bytes().expect("checked when the page was decoded");
        (next(), next())
    }

    /// The first row whose key is not below `key`.
    fn seek(&self, key: &[u8]) -> usize {
        self.starts.partition_point(|at| {
            let mut from = Reader(&self.raw[*at as usize..]);
            from.bytes().expect("checked when the page was decoded") < key
        })
    }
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
pub(crate) struct Builder {
    out: Pieces,
    table: Option<TableWriter>,
    done: BTreeMap<u8, TableMeta>,
    blobs: BTreeMap<u8, Piece>,
}

impl Builder {
    pub fn create(root: &(impl Root + ?Sized), path: &Path) -> io::Result<Self> {
        Ok(Self {
            out: Pieces::create(root, path)?,
            table: None,
            done: BTreeMap::new(),
            blobs: BTreeMap::new(),
        })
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

    /// Add bytes that are read whole.
    pub fn blob(&mut self, blob: u8, bytes: &[u8]) -> io::Result<()> {
        self.end_table()?;
        let piece = self.out.put(bytes)?;
        self.blobs.insert(blob, piece);
        Ok(())
    }

    /// Write what is left and make the file durable.
    pub fn finish(mut self, summary: &Summary) -> io::Result<()> {
        self.end_table()?;
        let mut body = Vec::new();
        let block = &summary.block;
        body.extend_from_slice(&block.shard.to_le_bytes());
        body.extend_from_slice(&block.local.to_le_bytes());
        body.extend_from_slice(&block.len.to_le_bytes());
        body.extend_from_slice(&block.sum);
        body.extend_from_slice(&block.claims.to_le_bytes());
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
        body.push(self.blobs.len() as u8);
        for (blob, piece) in &self.blobs {
            body.push(*blob);
            piece.encode(&mut body);
        }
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

type Contents = (Summary, BTreeMap<u8, Piece>, BTreeMap<u8, TableMeta>);

fn decode_summary(body: &[u8]) -> io::Result<Contents> {
    let mut from = Reader(body);
    let mut summary = Summary::new(Covered {
        shard: from.u16()?,
        local: from.u64()?,
        len: from.u64()?,
        sum: from.array()?,
        claims: from.u64()?,
    });
    if from.u8()? != 0 {
        summary.span = Some((from.revision()?, from.revision()?));
    }
    for _ in 0..from.u32()? {
        summary.newest.insert(from.u32()?, from.revision()?);
    }
    let mut blobs = BTreeMap::new();
    for _ in 0..from.u8()? {
        blobs.insert(from.u8()?, Piece::decode(&mut from)?);
    }
    let mut tables = BTreeMap::new();
    for _ in 0..from.u8()? {
        let table = from.u8()?;
        let index = Piece::decode(&mut from)?;
        let rows = from.u64()?;
        tables.insert(table, TableMeta { index, rows });
    }
    from.end()?;
    Ok((summary, blobs, tables))
}

#[derive(Debug)]
struct Table {
    meta: TableMeta,
    /// Read when first needed, and then kept.
    pages: OnceLock<Vec<Page>>,
    /// The page read last. Lookups in key order find most rows in it.
    last: ArcSwapOption<(usize, Rows)>,
}

/// An open catalogue.
#[derive(Debug)]
pub(crate) struct Catalogue {
    source: Source,
    summary: Summary,
    blobs: BTreeMap<u8, Piece>,
    tables: BTreeMap<u8, Table>,
}

impl Catalogue {
    /// Read the summary of the catalogue at `path`, and nothing else.
    pub fn open(root: &(impl Root + ?Sized), path: &Path) -> io::Result<Self> {
        let (source, at) = Source::open(root, path)?;
        let (summary, blobs, tables) = decode_summary(&source.get(&at)?)?;
        let tables = tables.into_iter().map(|(table, meta)| {
            let table_of = Table {
                meta,
                pages: OnceLock::new(),
                last: ArcSwapOption::empty(),
            };
            (table, table_of)
        });
        Ok(Self {
            source,
            summary,
            blobs,
            tables: tables.collect(),
        })
    }

    pub fn summary(&self) -> &Summary {
        &self.summary
    }

    pub fn blob(&self, blob: u8) -> io::Result<Vec<u8>> {
        let piece = self.blobs.get(&blob);
        self.source
            .get(piece.ok_or_else(|| damaged("a blob is missing"))?)
    }

    fn pages<'a>(&'a self, table: &'a Table) -> io::Result<&'a [Page]> {
        if let Some(pages) = table.pages.get() {
            return Ok(pages);
        }
        let found = decode_index(&self.source.get(&table.meta.index)?)?;
        Ok(table.pages.get_or_init(|| found))
    }

    fn page(&self, table: &Table, at: usize) -> io::Result<Arc<(usize, Rows)>> {
        if let Some(last) = table.last.load_full().filter(|last| last.0 == at) {
            return Ok(last);
        }
        let piece = self.pages(table)?[at].piece;
        let rows = Arc::new((at, Rows::decode(self.source.get(&piece)?)?));
        table.last.store(Some(Arc::clone(&rows)));
        Ok(rows)
    }

    /// Hand `each` the rows of `table` from `key` on, in key order, until it
    /// says to stop.
    pub fn from(
        &self,
        table: u8,
        key: &[u8],
        mut each: impl FnMut(&[u8], &[u8]) -> bool,
    ) -> io::Result<()> {
        let Some(table) = self.tables.get(&table) else {
            return Ok(());
        };
        let pages = self.pages(table)?;
        let first = pages
            .partition_point(|page| page.first.as_slice() <= key)
            .saturating_sub(1);
        for at in first..pages.len() {
            let page = self.page(table, at)?;
            let rows = &page.1;
            let start = if at == first { rows.seek(key) } else { 0 };
            for row in start..rows.starts.len() {
                let (key, value) = rows.row(row);
                if !each(key, value) {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Every row of `table`, a page at a time.
    pub fn scan(&self, table: u8) -> Scan<'_> {
        Scan {
            catalogue: self,
            table: self.tables.get(&table),
            page: 0,
            rows: None,
            row: 0,
        }
    }
}

/// Reads a table front to back.
pub(crate) struct Scan<'a> {
    catalogue: &'a Catalogue,
    table: Option<&'a Table>,
    /// The page to read next.
    page: usize,
    rows: Option<Rows>,
    row: usize,
}

impl Scan<'_> {
    pub fn next(&mut self) -> io::Result<Option<TableRow>> {
        let Some(table) = self.table else {
            return Ok(None);
        };
        loop {
            if let Some(rows) = self.rows.as_ref().filter(|r| self.row < r.starts.len()) {
                let (key, value) = rows.row(self.row);
                self.row += 1;
                return Ok(Some((key.to_vec(), value.to_vec())));
            }
            let Some(page) = self.catalogue.pages(table)?.get(self.page) else {
                return Ok(None);
            };
            self.rows = Some(Rows::decode(self.catalogue.source.get(&page.piece)?)?);
            self.page += 1;
            self.row = 0;
        }
    }
}

// ---------------------------------------------------------------------------
// The filter
// ---------------------------------------------------------------------------

/// Says of an id that it is certainly not there, or that it may be: 10 bits
/// an id, all in one 64-byte line, wrong about once in a hundred.
#[derive(Debug)]
pub(crate) struct Filter {
    bits: Vec<u8>,
}

const LINE: usize = 64;
const PROBES: u32 = 6;

impl Filter {
    /// Of any id: what to believe of a filter that cannot be read.
    pub fn any() -> Self {
        Self {
            bits: vec![0xFF; LINE],
        }
    }

    pub fn of(ids: impl ExactSizeIterator<Item = NodeId>) -> Self {
        let lines = (ids.len() * 10).div_ceil(LINE * 8);
        let mut out = Self {
            bits: vec![0; lines * LINE],
        };
        for id in ids {
            let (line, hash) = out.place(id);
            for (byte, bit) in Self::probes(hash) {
                out.bits[line + byte] |= bit;
            }
        }
        out
    }

    pub fn decode(bits: Vec<u8>) -> io::Result<Self> {
        if bits.len() % LINE == 0 {
            Ok(Self { bits })
        } else {
            Err(damaged("a filter is cut short"))
        }
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bits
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

    pub fn may_hold(&self, id: NodeId) -> bool {
        if self.bits.is_empty() {
            return false;
        }
        let (line, hash) = self.place(id);
        Self::probes(hash).all(|(byte, bit)| self.bits[line + byte] & bit != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE: u8 = 3;
    const BLOB: u8 = 9;

    fn row(n: u32) -> TableRow {
        // Three rows to a key prefix, and values of every length to 40.
        let key = [(n / 3).to_be_bytes(), n.to_be_bytes()].concat();
        (key, vec![n as u8; n as usize % 41])
    }

    const ROWS: u32 = 9_000;

    fn write(path: &Path) -> Summary {
        let root = path.parent().unwrap();
        let mut summary = Summary::new(Covered {
            shard: 6,
            local: 4,
            len: 99,
            sum: [7; 32],
            claims: 5,
        });
        for n in [9u64, 2, 40, 11] {
            summary.note(SessionId(n as u32 % 2), RevisionId::legacy(n));
        }
        let mut out = Builder::create(root, path).unwrap();
        for n in 0..ROWS {
            let (key, value) = row(n);
            out.push(TABLE, &key, &value).unwrap();
        }
        out.push(TABLE + 1, b"one", b"row").unwrap();
        out.blob(BLOB, b"a blob").unwrap();
        out.finish(&summary).unwrap();
        summary
    }

    fn all(got: &Catalogue, table: u8) -> io::Result<Vec<TableRow>> {
        let mut scan = got.scan(table);
        let mut out = Vec::new();
        while let Some(row) = scan.next()? {
            out.push(row);
        }
        Ok(out)
    }

    #[test]
    fn a_file_reads_back_as_it_was_written() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.cat");
        let summary = write(&path);
        let got = Catalogue::open(dir.path(), &path).unwrap();
        assert_eq!(got.summary(), &summary);
        assert_eq!(
            summary.span,
            Some((RevisionId::legacy(2), RevisionId::legacy(40)))
        );
        assert_eq!(summary.newest[&1], RevisionId::legacy(11));
        assert_eq!(got.blob(BLOB).unwrap(), b"a blob");
        assert!(got.blob(BLOB + 1).is_err());
        let want: Vec<_> = (0..ROWS).map(row).collect();
        assert_eq!(all(&got, TABLE).unwrap(), want);
        assert_eq!(all(&got, TABLE + 1).unwrap().len(), 1);
        assert_eq!(all(&got, TABLE + 2).unwrap(), []);
        for from in (0..ROWS / 3 + 2).step_by(7) {
            let mut found = Vec::new();
            let key = from.to_be_bytes();
            let each = |key: &[u8], value: &[u8]| {
                found.push((key.to_vec(), value.to_vec()));
                found.len() < 5
            };
            got.from(TABLE, &key, each).unwrap();
            let at = (from * 3).min(ROWS) as usize;
            assert_eq!(found, want[at..want.len().min(at + 5)]);
        }
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn damage_is_an_error_and_never_an_answer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.cat");
        write(&path);
        let good = fs::read(&path).unwrap();
        let read = |bytes: &[u8]| -> io::Result<usize> {
            fs::write(&path, bytes).unwrap();
            let got = Catalogue::open(dir.path(), &path)?;
            got.blob(BLOB)?;
            Ok(all(&got, TABLE)?.len() + all(&got, TABLE + 1)?.len())
        };
        // Any byte but the magic at the start, which nothing reads.
        for at in (MAGIC.len()..good.len()).step_by(good.len() / 400) {
            let mut bad = good.clone();
            bad[at] ^= 1 << (at % 8);
            assert!(read(&bad).is_err(), "a flip at {at} of {}", good.len());
            assert!(read(&good[..at]).is_err(), "cut at {at}");
        }
        assert_eq!(read(&good).unwrap(), ROWS as usize + 1);
    }

    #[test]
    fn a_filter_never_misses_and_is_seldom_wrong() {
        let id = |n: u128| NodeId::from_raw((n << 70) | (n % 3));
        let filter = Filter::of((0..5_000).map(id).collect::<Vec<_>>().into_iter());
        assert!((0..5_000).all(|n| filter.may_hold(id(n))));
        let wrong = (5_000..25_000).filter(|n| filter.may_hold(id(*n))).count();
        assert!(wrong < 600, "wrong {wrong} times in 20,000");
        assert!(!Filter::of([].into_iter()).may_hold(id(1)));
        assert!(Filter::any().may_hold(id(1)));
    }

    #[test]
    fn revision_bytes_sort_as_revisions() {
        let stamp = |n: u64| HlcStamp {
            physical_ms: n / 3,
            logical: (n % 3) as u16,
            session: n as u32 % 5,
            sequence: n as u32,
        };
        let mut revisions: Vec<RevisionId> = (0..500)
            .map(|n| RevisionId::from_stamp(stamp(n * 37 % 501)))
            .collect();
        revisions.extend((0..50).map(RevisionId::legacy));
        let mut bytes: Vec<[u8; 16]> = revisions.iter().map(|r| revision_bytes(*r)).collect();
        revisions.sort();
        bytes.sort_unstable();
        let back: Vec<RevisionId> = bytes.into_iter().map(revision_from).collect();
        assert_eq!(back, revisions);
    }
}
