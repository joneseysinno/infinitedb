//! Block file: magic, identity, the sorted id filter, then the claims.

use crate::sealed::{self, FileCipher, FileKind, Nonces, Root};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::block::{BlockId, CompressedPage, DecodedBlock, Layout, PageRef, SealedBlock};
use crate::block_cache::BlockCache;
use crate::claim::Claim;
use crate::claim_codec::{decode_claim, encode_claim};
use crate::claim_order::ClaimOrder;
use crate::ids::{NodeId, RevisionId};
use crate::saved::{self, ShardBase};
use crate::shard_view::RevisionMeta;
use std::collections::{BTreeMap, HashSet};

const MAGIC: &[u8; 8] = b"IDB_BLK6";
/// Block format 7 (D-050-63): the same claims, in LZ4-compressed pages.
/// The canonical claim bytes inside a page do not change.
const MAGIC_COMPRESSED: &[u8; 8] = b"IDB_BLK7";
const SUM_MAGIC: &[u8; 8] = b"IDB_BSUM";
pub(crate) const TRAILER_LEN: usize = 8 + 32;
/// Block format 8 (D-050-91), in an encrypted database: a sealed file's
/// header, then a sealed record that starts with this and holds what comes
/// before the pages of format 7 with the table of the pages, then each
/// compressed page as a sealed piece. The pieces carry their own checks, so
/// there is no trailer.
const MAGIC_SEALED: &[u8; 8] = b"IDB_BLK8";

/// The checksum in the last bytes of a plain block file, if it has one.
pub(crate) fn trailer_sum(trailer: &[u8; TRAILER_LEN]) -> Option<[u8; 32]> {
    trailer.strip_prefix(SUM_MAGIC)?.try_into().ok()
}

/// Write `block` durably at `path`, plain, and return its page layout.
pub fn write_block(path: &Path, block: &SealedBlock) -> io::Result<Layout> {
    write_decoded(path, block.id(), &block.decoded(), false)
}

/// Write `block` into the database at `root`: compressed when the
/// database is format 9, so a build that cannot read compressed blocks
/// never opens it (D-050-63), and sealed when it is encrypted.
pub fn write_block_in(root: &(impl Root + ?Sized), block: &SealedBlock) -> io::Result<Layout> {
    let path = block_path(root, block.id());
    if let Some((header, cipher)) = sealed::start(root, &path, FileKind::Block)? {
        let (bytes, pages) = seal_block(block.id(), &block.decoded(), &header, &cipher)?;
        write_file(&path, &bytes)?;
        return Ok(Layout::sealed(&block.decoded(), &pages, cipher));
    }
    let compress = crate::format::read_format(root)?
        .is_some_and(|found| found >= crate::format::FORMAT_VERSION_V9);
    write_decoded(&path, block.id(), &block.decoded(), compress)
}

/// `block` as a sealed file that starts with `header`, and its pages.
fn seal_block(
    id: BlockId,
    block: &DecodedBlock,
    header: &[u8],
    cipher: &FileCipher,
) -> io::Result<(Vec<u8>, Vec<CompressedPage>)> {
    let mut plain = Vec::new();
    let spans = records(block, &mut plain)?;
    let runs = crate::block::page_runs(block, &spans);
    let ids = sorted_ids(block.claims());
    let mut front = MAGIC_SEALED.to_vec();
    front.extend_from_slice(&id.shard.to_le_bytes());
    front.extend_from_slice(&id.local.to_le_bytes());
    front.extend_from_slice(&(ids.len() as u32).to_le_bytes());
    for id in &ids {
        front.extend_from_slice(&id.raw().to_le_bytes());
    }
    front.extend_from_slice(&(block.len() as u32).to_le_bytes());
    front.extend_from_slice(&(runs.len() as u32).to_le_bytes());
    // A page's place depends on the length of the front, which is known: it
    // has one entry of a fixed width for each page.
    let first = header.len() + sealed::RECORD_EXTRA + front.len() + runs.len() * PAGE_ENTRY;
    let mut body = Vec::new();
    let mut pages = Vec::with_capacity(runs.len());
    for run in &runs {
        let raw = &plain[run.bytes.clone()];
        let packed = lz4_flex::block::compress(raw);
        let offset = (first + body.len()) as u64;
        let before = body.len();
        cipher.seal(offset, &packed, &mut body)?;
        let page = CompressedPage {
            start: run.claims.start as u32,
            count: run.claims.len() as u32,
            offset,
            len: (body.len() - before) as u32,
            raw_len: raw.len() as u32,
        };
        front.extend_from_slice(&page.count.to_le_bytes());
        front.extend_from_slice(&page.raw_len.to_le_bytes());
        front.extend_from_slice(&page.len.to_le_bytes());
        pages.push(page);
    }
    let mut out = Vec::with_capacity(first + body.len());
    out.extend_from_slice(header);
    cipher.seal_record(header.len() as u64, &front, &mut out, &mut Nonces::new(1))?;
    debug_assert_eq!(out.len(), first);
    out.extend_from_slice(&body);
    Ok((out, pages))
}

/// Bytes of one page in the table: claims, bytes decompressed, bytes stored.
const PAGE_ENTRY: usize = 12;

fn write_decoded(
    path: &Path,
    id: BlockId,
    block: &DecodedBlock,
    compress: bool,
) -> io::Result<Layout> {
    let ids = sorted_ids(block.claims());
    let mut bytes = Vec::new();
    bytes.extend_from_slice(if compress { MAGIC_COMPRESSED } else { MAGIC });
    bytes.extend_from_slice(&id.shard.to_le_bytes());
    bytes.extend_from_slice(&id.local.to_le_bytes());
    bytes.extend_from_slice(&(ids.len() as u32).to_le_bytes());
    for id in &ids {
        bytes.extend_from_slice(&id.raw().to_le_bytes());
    }
    bytes.extend_from_slice(&(block.len() as u32).to_le_bytes());
    let layout = if compress {
        // Records as a plain block would hold them, paged as a plain block
        // pages them; then each page is compressed on its own, so a point
        // read still decodes one page.
        let mut plain = Vec::new();
        let spans = records(block, &mut plain)?;
        let paged = Layout::build(block, &spans, &plain);
        bytes.extend_from_slice(&(paged.pages.len() as u32).to_le_bytes());
        let mut pages = Vec::with_capacity(paged.pages.len());
        for page in paged.pages.iter() {
            let raw = &plain[page.offset as usize..(page.offset + u64::from(page.len)) as usize];
            let packed = lz4_flex::block::compress(raw);
            bytes.extend_from_slice(&page.count.to_le_bytes());
            bytes.extend_from_slice(&page.len.to_le_bytes());
            bytes.extend_from_slice(&(packed.len() as u32).to_le_bytes());
            pages.push(CompressedPage {
                start: page.start,
                count: page.count,
                offset: bytes.len() as u64,
                len: packed.len() as u32,
                raw_len: page.len,
            });
            bytes.extend_from_slice(&packed);
        }
        Layout::from_pages(block, &pages, &bytes)
    } else {
        let spans = records(block, &mut bytes)?;
        Layout::build(block, &spans, &bytes)
    };
    // Trailer (M6): a reader that predates it stops after the last claim
    // and never reads these bytes, so the block format stays 6.
    let sum = blake3::hash(&bytes);
    bytes.extend_from_slice(SUM_MAGIC);
    bytes.extend_from_slice(sum.as_bytes());
    write_file(path, &bytes)?;
    Ok(layout)
}

/// Write a block file durably, whole or not at all.
fn write_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        crate::fsio::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, path)?;
    // The caller truncates the tail next. Without this, a power loss can keep
    // the truncate and lose the rename, and the claims are in neither place.
    crate::fsio::sync_parent(path)
}

/// Append each claim's length-prefixed record to `out`; return where each
/// sits in `out`.
fn records(block: &DecodedBlock, out: &mut Vec<u8>) -> io::Result<Spans> {
    let mut spans = Vec::with_capacity(block.len());
    for claim in block.claims() {
        let encoded = encode_claim(claim);
        let len = u32::try_from(encoded.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "claim encoding exceeds u32")
        })?;
        spans.push((out.len() as u64, len + 4));
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&encoded);
    }
    Ok(spans)
}

/// Read one page of a block file back and check it against the sum taken
/// when the block was written or opened (D-050-51).
pub fn read_page(path: &Path, page: &PageRef) -> io::Result<Vec<crate::claim::Claim>> {
    read_page_with(path, page, None)
}

/// [`read_page`] of a block that `cipher` opens, if it is a sealed one.
pub(crate) fn read_page_with(
    path: &Path,
    page: &PageRef,
    cipher: Option<&FileCipher>,
) -> io::Result<Vec<crate::claim::Claim>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(page.offset))?;
    let mut bytes = vec![0u8; page.len as usize];
    file.read_exact(&mut bytes)?;
    if let Some(cipher) = cipher {
        bytes = cipher
            .open(page.offset, &bytes)
            .ok_or_else(|| corrupt("block page does not decrypt"))?;
    } else if blake3::hash(&bytes).as_bytes()[..16] != page.sum {
        return Err(corrupt("block page checksum mismatch"));
    }
    let bytes = if page.raw_len == 0 {
        bytes
    } else {
        inflate(&bytes, page.raw_len as usize)?
    };
    let mut cursor = Cursor {
        bytes: &bytes,
        at: 0,
    };
    let mut claims = Vec::with_capacity(page.count as usize);
    for _ in 0..page.count {
        let len = cursor.u32()? as usize;
        let encoded = cursor.take(len)?;
        claims.push(decode_claim(encoded).map_err(|err| corrupt(&err.to_string()))?);
    }
    if cursor.left() != 0 {
        return Err(corrupt("block page has trailing bytes"));
    }
    Ok(claims)
}

/// Decompress one page to exactly `raw_len` bytes.
fn inflate(packed: &[u8], raw_len: usize) -> io::Result<Vec<u8>> {
    // A page is at most a few PAGE_BYTES of records; a length far past that
    // is corruption, refused before anything is allocated.
    if raw_len > MAX_RAW_PAGE {
        return Err(corrupt("compressed page is too large"));
    }
    let mut out = vec![0u8; raw_len];
    match lz4_flex::block::decompress_into(packed, &mut out) {
        Ok(n) if n == raw_len => Ok(out),
        _ => Err(corrupt("compressed page does not decompress")),
    }
}

/// The largest decompressed page accepted: one claim may exceed
/// `PAGE_BYTES` on its own, so this bounds a page by the largest claim.
const MAX_RAW_PAGE: usize = crate::validate::MAX_PAYLOAD_BYTES + (64 << 20);

/// Bounds-checked reads over a block's bytes. Every count and length is
/// checked against the bytes left before anything is allocated (M6).
struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(n)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| corrupt("block truncated"))?;
        let out = &self.bytes[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn left(&self) -> usize {
        self.bytes.len() - self.at
    }

    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn u128(&mut self) -> io::Result<u128> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }

    /// A count of items at least `min_bytes` each that the bytes left can hold.
    fn count(&mut self, min_bytes: usize) -> io::Result<usize> {
        let count = self.u32()? as usize;
        if count.saturating_mul(min_bytes) > self.left() {
            return Err(corrupt("block count exceeds its bytes"));
        }
        Ok(count)
    }
}

fn corrupt(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

/// The sorted, distinct ids of `claims`: the id list a block file stores.
fn sorted_ids(claims: &[crate::claim::Claim]) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = claims.iter().map(crate::claim::Claim::id).collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Read and check a block file of a database that is not encrypted. The
/// block is pinned in memory.
pub fn read_block(path: &Path) -> io::Result<SealedBlock> {
    Ok(read_block_with_layout(path)?.0)
}

/// [`read_block`], with the file's page layout.
pub fn read_block_with_layout(path: &Path) -> io::Result<(SealedBlock, Layout)> {
    let bytes = fs::read(path)?;
    if sealed::is_sealed(&bytes) {
        return Err(sealed::locked(path));
    }
    with_layout(&bytes)
}

/// [`read_block_with_layout`] of a file of the database at `root`.
fn read_block_in(root: &(impl Root + ?Sized), path: &Path) -> io::Result<(SealedBlock, Layout)> {
    let bytes = fs::read(path)?;
    let Some(cipher) = sealed::cipher(root, path, FileKind::Block, &bytes)? else {
        return with_layout(&bytes);
    };
    let (id, decoded, pages) = open_block(&bytes, &cipher)?;
    let layout = Layout::sealed(&decoded, &pages, cipher);
    Ok((SealedBlock::from_decoded(id, Arc::new(decoded)), layout))
}

/// Write the block at `path` of `old` into `new`. Returns whether it reads
/// back the same.
pub(crate) fn copy_block(old: &impl Root, new: &impl Root, path: &Path) -> io::Result<bool> {
    let (block, _) = read_block_in(old, path)?;
    if block_path(old, block.id()) != path {
        return Err(corrupt("block file names a different block"));
    }
    write_block_in(new, &block)?;
    let (copy, _) = read_block_in(new, &block_path(new, block.id()))?;
    Ok(copy.id() == block.id() && copy.decoded().claims() == block.decoded().claims())
}

/// Read every claim of the block file `path` of `root`, whose content is
/// `bytes`, and drop them again. An error says what is wrong with it.
pub(crate) fn check_block(root: &impl Root, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let id = match sealed::cipher(root, path, sealed::FileKind::Block, bytes)? {
        Some(cipher) => open_block(bytes, &cipher)?.0,
        None => decode_block(bytes)?.0,
    };
    if block_path(root, id) != path {
        return Err(corrupt("block file names a different block"));
    }
    Ok(())
}

fn with_layout(bytes: &[u8]) -> io::Result<(SealedBlock, Layout)> {
    let (id, decoded, paging) = decode_block(bytes)?;
    let layout = match &paging {
        Paging::Plain(spans) => Layout::build(&decoded, spans, bytes),
        Paging::Compressed(pages) => Layout::from_pages(&decoded, pages, bytes),
    };
    Ok((
        SealedBlock::from_decoded(id, std::sync::Arc::new(decoded)),
        layout,
    ))
}

/// Read a block file back after eviction. It must still be block `expect`.
pub fn read_decoded(path: &Path, expect: BlockId) -> io::Result<DecodedBlock> {
    read_stored(path, expect, &Layout::default())
}

/// [`read_decoded`] of a file laid out as `layout`.
pub(crate) fn read_stored(
    path: &Path,
    expect: BlockId,
    layout: &Layout,
) -> io::Result<DecodedBlock> {
    let bytes = fs::read(path)?;
    let (id, decoded) = match &layout.cipher {
        Some(cipher) => {
            let (id, decoded, _) = open_block(&bytes, cipher)?;
            (id, decoded)
        }
        None => {
            let (id, decoded, _) = decode_block(&bytes)?;
            (id, decoded)
        }
    };
    if id != expect {
        return Err(corrupt("block file names a different block"));
    }
    Ok(decoded)
}

/// Where each claim's record sits in a block file: byte offset, length.
type Spans = Vec<(u64, u32)>;

/// How a block file's claims sit on disk.
enum Paging {
    /// A plain block: each claim's record, offset and length.
    Plain(Spans),
    /// A compressed block: its pages.
    Compressed(Vec<CompressedPage>),
}

/// The claims of one page's records.
fn page_claims(raw: &[u8], count: u32, claims: &mut Vec<Claim>) -> io::Result<()> {
    let mut inner = Cursor { bytes: raw, at: 0 };
    for _ in 0..count {
        let n = inner.u32()? as usize;
        let encoded = inner.take(n)?;
        claims.push(decode_claim(encoded).map_err(|err| corrupt(&err.to_string()))?);
    }
    if inner.left() != 0 || count == 0 {
        return Err(corrupt("compressed page does not hold its claims"));
    }
    Ok(())
}

/// The block in the sealed file `bytes`, and its pages.
fn open_block(
    bytes: &[u8],
    cipher: &FileCipher,
) -> io::Result<(BlockId, DecodedBlock, Vec<CompressedPage>)> {
    let rest = bytes
        .get(sealed::HEADER..)
        .ok_or_else(|| corrupt("block truncated"))?;
    let (front, len) = cipher
        .open_record(sealed::HEADER as u64, rest)
        .map_err(|why| corrupt(&format!("the front of the block {why}")))?;
    let mut cursor = Cursor {
        bytes: &front,
        at: 0,
    };
    if cursor.take(8)? != MAGIC_SEALED {
        return Err(corrupt("block magic mismatch"));
    }
    let shard = cursor.u16()?;
    let local = cursor.u64()?;
    let id_count = cursor.count(16)?;
    let mut ids = Vec::with_capacity(id_count);
    for _ in 0..id_count {
        ids.push(NodeId::from_raw(cursor.u128()?));
    }
    let claim_count = cursor.u32()? as usize;
    let page_count = cursor.count(PAGE_ENTRY)?;
    let mut pages = Vec::with_capacity(page_count);
    let mut claims = Vec::new();
    let mut at = sealed::HEADER + len;
    for _ in 0..page_count {
        let (count, raw_len, len) = (cursor.u32()?, cursor.u32()?, cursor.u32()?);
        let packed = at
            .checked_add(len as usize)
            .and_then(|end| bytes.get(at..end))
            .and_then(|piece| cipher.open(at as u64, piece))
            .ok_or_else(|| corrupt("block page does not decrypt"))?;
        let start = u32::try_from(claims.len()).map_err(|_| corrupt("too many claims"))?;
        page_claims(&inflate(&packed, raw_len as usize)?, count, &mut claims)?;
        pages.push(CompressedPage {
            start,
            count,
            offset: at as u64,
            len,
            raw_len,
        });
        at += len as usize;
    }
    if at != bytes.len() || cursor.left() != 0 {
        return Err(corrupt("block has trailing bytes"));
    }
    if claims.len() != claim_count || sorted_ids(&claims) != ids {
        return Err(corrupt("block does not hold the claims it lists"));
    }
    let decoded = DecodedBlock::from_ordered(claims)
        .map_err(|_| corrupt("compressed block is not in block order"))?;
    Ok((BlockId { shard, local }, decoded, pages))
}

/// The block, and where its claims sit, in decoded order.
fn decode_block(bytes: &[u8]) -> io::Result<(BlockId, DecodedBlock, Paging)> {
    let mut cursor = Cursor { bytes, at: 0 };
    let compressed = match cursor.take(8)? {
        magic if magic == MAGIC => false,
        magic if magic == MAGIC_COMPRESSED => true,
        _ => return Err(corrupt("block magic mismatch")),
    };
    let shard = cursor.u16()?;
    let local = cursor.u64()?;
    let id_count = cursor.count(16)?;
    let mut ids = Vec::with_capacity(id_count);
    for _ in 0..id_count {
        ids.push(NodeId::from_raw(cursor.u128()?));
    }
    let mut claims = Vec::new();
    let paging = if compressed {
        let claim_count = cursor.u32()? as usize;
        let page_count = cursor.count(12)?;
        let mut pages = Vec::with_capacity(page_count);
        for _ in 0..page_count {
            let count = cursor.u32()?;
            let raw_len = cursor.u32()?;
            let len = cursor.u32()?;
            let offset = cursor.at as u64;
            let raw = inflate(cursor.take(len as usize)?, raw_len as usize)?;
            let start = u32::try_from(claims.len()).map_err(|_| corrupt("too many claims"))?;
            page_claims(&raw, count, &mut claims)?;
            pages.push(CompressedPage {
                start,
                count,
                offset,
                len,
                raw_len,
            });
        }
        if claims.len() != claim_count {
            return Err(corrupt("block claim count does not match its pages"));
        }
        Paging::Compressed(pages)
    } else {
        let claim_count = cursor.count(4)?;
        claims.reserve(claim_count);
        let mut spans = Vec::with_capacity(claim_count);
        for _ in 0..claim_count {
            let at = cursor.at as u64;
            let len = cursor.u32()? as usize;
            let encoded = cursor.take(len)?;
            let claim = decode_claim(encoded).map_err(|err| corrupt(&err.to_string()))?;
            spans.push((at, len as u32 + 4));
            claims.push(claim);
        }
        Paging::Plain(spans)
    };
    let body_end = cursor.at;
    match cursor.left() {
        // A block written before the checksum trailer.
        0 => {}
        TRAILER_LEN => {
            if cursor.take(SUM_MAGIC.len())? != SUM_MAGIC {
                return Err(corrupt("block trailer magic mismatch"));
            }
            if cursor.take(32)? != blake3::hash(&bytes[..body_end]).as_bytes() {
                return Err(corrupt("block checksum mismatch"));
            }
        }
        _ => return Err(corrupt("block has trailing bytes")),
    }
    if sorted_ids(&claims) != ids {
        return Err(corrupt("block id filter does not match its claims"));
    }
    let claims = match DecodedBlock::from_ordered(claims) {
        Ok(decoded) => return Ok((BlockId { shard, local }, decoded, paging)),
        Err(claims) => claims,
    };
    // Files are written in block order, which keeps record i at claim i.
    // A file in another order (none is written) is re-sorted, and its spans
    // are reordered with it.
    let Paging::Plain(mut spans) = paging else {
        // Pages cover runs of claims in block order; nothing re-sorts them.
        return Err(corrupt("compressed block is not in block order"));
    };
    let keys: Vec<_> = claims.iter().map(Claim::residence_key).collect();
    let decoded = DecodedBlock::new(claims);
    let position: std::collections::HashMap<_, _> = decoded
        .claims()
        .iter()
        .enumerate()
        .map(|(at, claim)| (claim.residence_key(), at))
        .collect();
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by_key(|at| position[&keys[*at]]);
    spans = order.into_iter().map(|at| spans[at]).collect();
    Ok((BlockId { shard, local }, decoded, Paging::Plain(spans)))
}

pub fn block_path(root: &(impl Root + ?Sized), id: BlockId) -> std::path::PathBuf {
    root.path()
        .join("shards")
        .join(id.shard.to_string())
        .join("blocks")
        .join(format!("{:016x}.blk", id.local))
}

/// A revision's row and the id it belongs to.
pub(crate) type IdRow = (NodeId, RevisionMeta);

/// A claim's residence key.
pub(crate) type Key = (NodeId, RevisionId);

/// A shard's blocks as `load_shard_blocks` found them.
#[derive(Debug, Default)]
pub struct ShardBlocks {
    /// Readable blocks in id order, each claim once.
    pub blocks: Vec<SealedBlock>,
    /// The file and page layout of each block in `blocks`, same order.
    pub files: Vec<(PathBuf, Layout)>,
    /// Blocks that failed to read, by the id their file name gives, with
    /// the reason. Their files stay where they are.
    pub corrupt: Vec<(BlockId, String)>,
    /// The highest block number any file uses, readable or not. New blocks
    /// are numbered past it so a corrupt file is never overwritten.
    pub newest_local: Option<u64>,
    /// The revision rows of each block in `blocks`, same order, so that a
    /// shard's view is built without reading a block again (D-050-87).
    pub(crate) rows: Vec<Vec<IdRow>>,
    /// The oldest and newest revision of each block in `blocks`, same order.
    pub(crate) spans: Vec<Option<(RevisionId, RevisionId)>>,
    /// The rows of all of `blocks`, when their catalogues have them
    /// (D-050-88). Then no block was read, and `files`, `rows` and `spans`
    /// are empty.
    pub(crate) saved: Option<Arc<ShardBase>>,
}

impl ShardBlocks {
    /// Which of `keys` a block holds. Blocks are sealed in time order, so
    /// the keys of a later tail miss nearly every block on its span alone.
    pub(crate) fn sealed_among(&self, keys: &HashSet<Key>) -> HashSet<Key> {
        let mut out = HashSet::new();
        let Some((lo, hi)) = span_of(keys.iter().map(|key| key.1)) else {
            return out;
        };
        let apart = |span: Option<(RevisionId, RevisionId)>| {
            span.is_none_or(|(oldest, newest)| newest < lo || hi < oldest)
        };
        if let Some(base) = &self.saved {
            if !base.summaries().all(|summary| apart(summary.span)) {
                let held = |key: &&Key| {
                    let history = base.history(key.0);
                    history.is_some_and(|history| history.find(key.1).is_some())
                };
                out.extend(keys.iter().filter(held));
            }
            return out;
        }
        for (rows, span) in self.rows.iter().zip(&self.spans) {
            if apart(*span) {
                continue;
            }
            for (id, row) in rows {
                let revision = row.revision();
                if lo <= revision && revision <= hi && keys.contains(&(*id, revision)) {
                    out.insert((*id, revision));
                }
            }
        }
        out
    }

    /// The newest sealed revision of each session.
    pub(crate) fn newest_by_session(&self) -> BTreeMap<u32, RevisionId> {
        let mut out: BTreeMap<u32, RevisionId> = BTreeMap::new();
        for summary in self.saved.iter().flat_map(|base| base.summaries()) {
            for (session, newest) in &summary.newest {
                let held = out.entry(*session).or_insert(*newest);
                *held = (*newest).max(*held);
            }
        }
        for rows in &self.rows {
            // Neighbours are often of one session: look it up when it changes.
            for run in rows.chunk_by(|a, b| a.1.session() == b.1.session()) {
                let newest = run.iter().map(|(_, row)| row.revision()).max();
                let newest = newest.expect("a run is not empty");
                let held = out.entry(run[0].1.session().0).or_insert(newest);
                *held = newest.max(*held);
            }
        }
        out
    }
}

fn span_of(mut revisions: impl Iterator<Item = RevisionId>) -> Option<(RevisionId, RevisionId)> {
    let first = revisions.next()?;
    Some(revisions.fold((first, first), |(lo, hi), at| (lo.min(at), hi.max(at))))
}

/// Revisions more than one of `spans` covers, as disjoint ranges in order.
/// Only a claim in one of them can be in two blocks.
fn overlaps(
    spans: impl Iterator<Item = (RevisionId, RevisionId)>,
) -> Vec<(RevisionId, RevisionId)> {
    let mut spans: Vec<_> = spans.collect();
    spans.sort_unstable();
    let mut out: Vec<(RevisionId, RevisionId)> = Vec::new();
    let mut covered: Option<RevisionId> = None;
    for (lo, hi) in spans {
        if let Some(until) = covered.filter(|until| lo <= *until) {
            let shared = hi.min(until);
            match out.last_mut() {
                Some(last) if lo <= last.1 => last.1 = last.1.max(shared),
                _ => out.push((lo, shared)),
            }
        }
        covered = covered.max(Some(hi));
    }
    out
}

fn in_ranges(ranges: &[(RevisionId, RevisionId)], revision: RevisionId) -> bool {
    let after = ranges.partition_point(|(lo, _)| *lo <= revision);
    after > 0 && revision <= ranges[after - 1].1
}

fn local_from_name(name: &str) -> Option<u64> {
    u64::from_str_radix(name.strip_suffix(".blk")?, 16).ok()
}

/// Load a shard's blocks in id order, each claim once (D-050-30).
///
/// Compaction writes the merged block, then deletes the blocks it
/// replaced. A crash between the two leaves both on disk, so a claim can
/// sit in a newer block and an older one. Newer blocks win: an older
/// block's copy of a claim a newer block holds is dropped, and an older
/// block left with nothing is deleted, since every claim in it is durable
/// in a newer block.
///
/// A block that fails to read (bad magic, a count past its bytes, a bad
/// checksum) is quarantined: reported in [`ShardBlocks::corrupt`] and left
/// on disk, and the rest of the shard opens (M6).
pub fn load_shard_blocks(root: &(impl Root + ?Sized), shard: u16) -> io::Result<ShardBlocks> {
    let mut loaded = load_blocks(root, &[shard], None, 1, None)?;
    Ok(loaded.pop().expect("one shard was asked for"))
}

/// [`load_shard_blocks`] of several shards, reading their files on up to
/// `threads` threads (D-050-87). With a bounded `cache`, each block's claims
/// go to it as soon as the block is read, so no more blocks are decoded at
/// once than there are threads. With `catalogues`, the order of the ledger's
/// claims, a shard whose blocks all have one reads those and no block
/// (D-050-88).
pub(crate) fn load_blocks(
    root: &(impl Root + ?Sized),
    shards: &[u16],
    cache: Option<&Arc<BlockCache>>,
    threads: usize,
    catalogues: Option<&ClaimOrder>,
) -> io::Result<Vec<ShardBlocks>> {
    let saved_in = cache.zip(catalogues);
    let mut out: Vec<ShardBlocks> = shards.iter().map(|_| ShardBlocks::default()).collect();
    let cache = cache.filter(|cache| cache.is_bounded());
    let mut files = Vec::new();
    for (at, shard) in shards.iter().enumerate() {
        let dir = root
            .path()
            .join("shards")
            .join(shard.to_string())
            .join("blocks");
        if !dir.exists() {
            continue;
        }
        let mut paths = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "blk") {
                paths.push(path);
            }
        }
        let name = |path: &PathBuf| local_from_name(&path.file_name()?.to_string_lossy());
        let locals: Vec<Option<u64>> = paths.iter().map(name).collect();
        saved::sweep(&dir, &locals)?;
        if let (Some((cache, order)), Some(locals)) =
            (saved_in, locals.into_iter().collect::<Option<Vec<_>>>())
        {
            if let Some(opened) = ShardBase::open(root, *shard, &locals, cache, order) {
                out[at].newest_local = locals.iter().max().copied();
                out[at].blocks = opened.blocks;
                out[at].saved = Some(Arc::new(opened.base));
                continue;
            }
        }
        files.extend(paths.into_iter().map(|path| (at, path)));
    }
    let read = crate::parallel::map(threads, files, |(at, path)| {
        let found = read_block_in(root, &path).map(|(block, layout)| {
            let block = Loaded::new(block, path.clone(), layout);
            if let Some(cache) = cache {
                block.evict(cache);
            }
            block
        });
        (at, path, found)
    });
    let mut found: Vec<Vec<Loaded>> = shards.iter().map(|_| Vec::new()).collect();
    for (at, path, read) in read {
        let text = path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        let named = local_from_name(&text);
        let newest = &mut out[at].newest_local;
        *newest = (*newest).max(named);
        match read {
            Ok(block) => {
                *newest = (*newest).max(Some(block.block.id().local));
                found[at].push(block);
            }
            Err(err) => {
                let id = BlockId {
                    shard: shards[at],
                    local: named.unwrap_or(u64::MAX),
                };
                out[at].corrupt.push((id, format!("{text}: {err}")));
            }
        }
    }
    let shards = out.into_iter().zip(found).collect();
    crate::parallel::map(threads, shards, |(mut out, found)| {
        out.corrupt.sort_by_key(|(id, _)| *id);
        for block in each_claim_once(root, found, cache)? {
            out.blocks.push(block.block);
            out.files.push((block.path, block.layout));
            out.rows.push(block.rows);
            out.spans.push(block.span);
        }
        Ok(out)
    })
    .into_iter()
    .collect()
}

/// A block read from its file, and what the open keeps of it.
struct Loaded {
    block: SealedBlock,
    path: PathBuf,
    layout: Layout,
    rows: Vec<IdRow>,
    span: Option<(RevisionId, RevisionId)>,
}

impl Loaded {
    fn new(block: SealedBlock, path: PathBuf, layout: Layout) -> Self {
        let rows = block_rows(&block);
        let span = span_of(rows.iter().map(|(_, row)| row.revision()));
        Self {
            block,
            path,
            layout,
            rows,
            span,
        }
    }

    fn evict(&self, cache: &Arc<BlockCache>) {
        self.block
            .make_evictable(self.path.clone(), self.layout.clone(), cache);
    }
}

/// The revision rows of `block`'s claims, in block order.
pub(crate) fn block_rows(block: &SealedBlock) -> Vec<IdRow> {
    let local = block.id().local;
    let decoded = block.decoded();
    let rows = decoded.claims().iter();
    rows.map(|claim| (claim.id(), RevisionMeta::from_claim(claim, local)))
        .collect()
}

/// `found` in id order, less every claim that a newer block holds too.
fn each_claim_once(
    root: &(impl Root + ?Sized),
    mut found: Vec<Loaded>,
    cache: Option<&Arc<BlockCache>>,
) -> io::Result<Vec<Loaded>> {
    found.sort_by_key(|loaded| loaded.block.id().local);
    let shared = overlaps(found.iter().filter_map(|loaded| loaded.span));
    if shared.is_empty() {
        return Ok(found);
    }
    let mut seen: HashSet<Key> = HashSet::new();
    let mut kept = Vec::with_capacity(found.len());
    for loaded in found.into_iter().rev() {
        let suspects: Vec<Key> = loaded
            .rows
            .iter()
            .map(|(id, row)| (*id, row.revision()))
            .filter(|key| in_ranges(&shared, key.1))
            .collect();
        let repeated = suspects.iter().filter(|key| seen.contains(key)).count();
        if repeated == loaded.rows.len() && repeated > 0 {
            // Pinned first, so that no page of it stays in the cache.
            loaded.block.pin();
            crate::fsio::remove_file(&loaded.path)?;
            continue;
        }
        let loaded = if repeated == 0 {
            loaded
        } else {
            // Pinned, so that no page of the old file stays in the cache
            // under the number the rewritten block has too.
            let claims = loaded.block.pin();
            let claims = claims
                .claims()
                .iter()
                .filter(|claim| !seen.contains(&claim.residence_key()))
                .cloned()
                .collect();
            let id = loaded.block.id();
            let trimmed = SealedBlock::seal(id.shard, id.local, claims);
            // The file must hold what memory holds: an evicted block is
            // read back from it (D-050-51). The claims dropped here are
            // durable in a newer block, so rewriting in place loses none.
            let layout = write_block_in(root, &trimmed)?;
            let trimmed = Loaded::new(trimmed, loaded.path, layout);
            if let Some(cache) = cache {
                trimmed.evict(cache);
            }
            trimmed
        };
        seen.extend(suspects);
        kept.push(loaded);
    }
    kept.reverse();
    Ok(kept)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{RevisionId, SpaceId};
    use crate::kind::Kind;

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
        .with_payload(vec![seq as u8])
    }

    #[test]
    fn a_block_roundtrips_and_stays_sorted() {
        let dir = tempfile::tempdir().unwrap();
        let block = SealedBlock::seal(2, 7, vec![claim(9, 2), claim(3, 1), claim(3, 4)]);
        let decoded = block.decoded();
        assert!(decoded.claims()[0].id() <= decoded.claims()[1].id());
        let path = block_path(dir.path(), block.id());
        write_block(&path, &block).unwrap();
        let loaded = read_block(&path).unwrap();
        assert_eq!(loaded.id(), block.id());
        assert_eq!(loaded.decoded().claims(), decoded.claims());
        let again = read_decoded(&path, block.id()).unwrap();
        assert_eq!(again.claims(), decoded.claims());
        assert!(read_decoded(&path, BlockId { shard: 2, local: 8 }).is_err());
        let ids: Vec<NodeId> = sorted_ids(decoded.claims());
        assert_eq!(ids, vec![NodeId::from_raw(3), NodeId::from_raw(9)]);
    }

    #[test]
    fn a_trimmed_block_is_rewritten_so_the_file_matches_memory() {
        let dir = tempfile::tempdir().unwrap();
        let older = SealedBlock::seal(0, 1, vec![claim(1, 1), claim(2, 1)]);
        let newer = SealedBlock::seal(0, 2, vec![claim(2, 1), claim(3, 1)]);
        for block in [&older, &newer] {
            write_block(&block_path(dir.path(), block.id()), block).unwrap();
        }
        let loaded = load_shard_blocks(dir.path(), 0).unwrap();
        assert_eq!(loaded.blocks.len(), 2);
        let reread = read_block(&block_path(dir.path(), older.id())).unwrap();
        assert_eq!(reread.decoded().claims(), &[claim(1, 1)]);
        assert_eq!(loaded.files[0].0, block_path(dir.path(), older.id()));
    }

    #[test]
    fn overlaps_are_what_two_spans_share() {
        let rev = RevisionId::legacy;
        let of = |spans: &[(u64, u64)]| -> Vec<(u64, u64)> {
            overlaps(spans.iter().map(|(lo, hi)| (rev(*lo), rev(*hi))))
                .into_iter()
                .map(|(lo, hi)| (lo.legacy_sequence(), hi.legacy_sequence()))
                .collect()
        };
        assert_eq!(of(&[(1, 4), (5, 9), (10, 10)]), vec![]);
        assert_eq!(of(&[(5, 9), (1, 5)]), vec![(5, 5)]);
        assert_eq!(of(&[(1, 20), (2, 4), (3, 6), (8, 9)]), vec![(2, 6), (8, 9)]);
        let ranges = [(rev(2), rev(6)), (rev(8), rev(9))];
        let inside: Vec<u64> = (0..12).filter(|n| in_ranges(&ranges, rev(*n))).collect();
        assert_eq!(inside, vec![2, 3, 4, 5, 6, 8, 9]);
    }

    #[test]
    fn a_crashed_compaction_reads_once_under_any_cache() {
        for budget in [None, Some(0), Some(1 << 20)] {
            let dir = tempfile::tempdir().unwrap();
            // 1 is wholly in 3, 2 is half in 3, 3 repeats them, 4 is newer.
            let blocks = [
                SealedBlock::seal(5, 1, vec![claim(1, 1), claim(2, 2)]),
                SealedBlock::seal(5, 2, vec![claim(3, 3), claim(4, 9)]),
                SealedBlock::seal(5, 3, vec![claim(1, 1), claim(2, 2), claim(3, 3)]),
                SealedBlock::seal(5, 4, vec![claim(5, 10)]),
            ];
            for block in &blocks {
                write_block(&block_path(dir.path(), block.id()), block).unwrap();
            }
            let cache = Arc::new(BlockCache::new(budget));
            let loaded = load_blocks(dir.path(), &[4, 5], Some(&cache), 3, None).unwrap();
            assert!(loaded[0].blocks.is_empty());
            let shard = &loaded[1];
            let locals: Vec<u64> = shard.blocks.iter().map(|block| block.id().local).collect();
            assert_eq!(locals, vec![2, 3, 4], "{budget:?}");
            assert!(!block_path(dir.path(), blocks[0].id()).exists());
            assert_eq!(shard.newest_local, Some(4));
            let half = &shard.blocks[0];
            assert_eq!(half.decoded().claims(), &[claim(4, 9)]);
            let id = |raw| NodeId::from_raw(raw);
            assert_eq!(half.find(id(4), RevisionId::legacy(9)), Some(claim(4, 9)));
            assert_eq!(half.find(id(3), RevisionId::legacy(3)), None);
            assert_eq!(
                shard.rows.iter().map(Vec::len).collect::<Vec<_>>(),
                [1, 3, 1]
            );

            let keys = [claim(4, 9), claim(4, 10), claim(9, 9), claim(1, 1)];
            let keys = keys.iter().map(Claim::residence_key).collect();
            let sealed = shard.sealed_among(&keys);
            assert_eq!(sealed.len(), 2);
            assert!(sealed.contains(&claim(4, 9).residence_key()));
            assert!(sealed.contains(&claim(1, 1).residence_key()));
            let newest = shard.newest_by_session();
            assert_eq!(newest.values().copied().max(), Some(RevisionId::legacy(10)));
        }
    }
}
