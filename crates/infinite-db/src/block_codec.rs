//! Block file: magic, identity, the sorted id filter, then the claims.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use crate::block::{BlockId, CompressedPage, DecodedBlock, Layout, PageRef, SealedBlock};
use crate::claim_codec::{decode_claim, encode_claim};
use crate::ids::{NodeId, RevisionId};
use std::collections::HashSet;

const MAGIC: &[u8; 8] = b"IDB_BLK6";
/// Block format 7 (D-050-63): the same claims, in LZ4-compressed pages.
/// The canonical claim bytes inside a page do not change.
const MAGIC_COMPRESSED: &[u8; 8] = b"IDB_BLK7";
const SUM_MAGIC: &[u8; 8] = b"IDB_BSUM";
const TRAILER_LEN: usize = 8 + 32;

/// Write `block` durably at `path`, plain, and return its page layout.
pub fn write_block(path: &Path, block: &SealedBlock) -> io::Result<Layout> {
    write_decoded(path, block.id(), &block.decoded(), false)
}

/// Write `block` into the database at `root`: compressed when the
/// database is format 9, so a build that cannot read compressed blocks
/// never opens it (D-050-63).
pub fn write_block_in(root: &Path, block: &SealedBlock) -> io::Result<Layout> {
    let compress = crate::format::read_format(root)?
        .is_some_and(|found| found >= crate::format::FORMAT_VERSION_V9);
    write_decoded(
        &block_path(root, block.id()),
        block.id(),
        &block.decoded(),
        compress,
    )
}

fn write_decoded(
    path: &Path,
    id: BlockId,
    block: &DecodedBlock,
    compress: bool,
) -> io::Result<Layout> {
    if let Some(parent) = path.parent() {
        crate::fsio::create_dir_all(parent)?;
    }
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
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, path)?;
    // The caller truncates the tail next. Without this, a power loss can keep
    // the truncate and lose the rename, and the claims are in neither place.
    crate::fsio::sync_parent(path)?;
    Ok(layout)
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
    use std::io::{Read, Seek, SeekFrom};
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(page.offset))?;
    let mut bytes = vec![0u8; page.len as usize];
    file.read_exact(&mut bytes)?;
    if blake3::hash(&bytes).as_bytes()[..16] != page.sum {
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

/// Read and check a block file. The block is pinned in memory.
pub fn read_block(path: &Path) -> io::Result<SealedBlock> {
    Ok(read_block_with_layout(path)?.0)
}

/// [`read_block`], with the file's page layout.
pub fn read_block_with_layout(path: &Path) -> io::Result<(SealedBlock, Layout)> {
    let bytes = fs::read(path)?;
    let (id, decoded, paging) = decode_block(&bytes)?;
    let layout = match &paging {
        Paging::Plain(spans) => Layout::build(&decoded, spans, &bytes),
        Paging::Compressed(pages) => Layout::from_pages(&decoded, pages, &bytes),
    };
    Ok((
        SealedBlock::from_decoded(id, std::sync::Arc::new(decoded)),
        layout,
    ))
}

/// Read a block file back after eviction. It must still be block `expect`.
pub fn read_decoded(path: &Path, expect: BlockId) -> io::Result<DecodedBlock> {
    let (id, decoded, _) = decode_block(&fs::read(path)?)?;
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
            let mut inner = Cursor { bytes: &raw, at: 0 };
            let start = u32::try_from(claims.len()).map_err(|_| corrupt("too many claims"))?;
            for _ in 0..count {
                let n = inner.u32()? as usize;
                let encoded = inner.take(n)?;
                claims.push(decode_claim(encoded).map_err(|err| corrupt(&err.to_string()))?);
            }
            if inner.left() != 0 || count == 0 || raw_len == 0 {
                return Err(corrupt("compressed page does not hold its claims"));
            }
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
    // Files are written in block order, so this keeps record i at claim i.
    // A file in another order (none is written) is re-sorted, and its spans
    // are reordered with it.
    let decoded = DecodedBlock::new(claims.clone());
    if decoded.claims() != claims.as_slice() {
        let Paging::Plain(mut spans) = paging else {
            // Pages cover runs of claims in block order; nothing re-sorts them.
            return Err(corrupt("compressed block is not in block order"));
        };
        let mut order: Vec<usize> = (0..claims.len()).collect();
        let position: std::collections::HashMap<_, _> = decoded
            .claims()
            .iter()
            .enumerate()
            .map(|(at, claim)| (claim.residence_key(), at))
            .collect();
        order.sort_by_key(|at| position[&claims[*at].residence_key()]);
        spans = order.into_iter().map(|at| spans[at]).collect();
        return Ok((BlockId { shard, local }, decoded, Paging::Plain(spans)));
    }
    Ok((BlockId { shard, local }, decoded, paging))
}

pub fn block_path(root: &Path, id: BlockId) -> std::path::PathBuf {
    root.join("shards")
        .join(id.shard.to_string())
        .join("blocks")
        .join(format!("{:016x}.blk", id.local))
}

/// A shard's blocks as `load_shard_blocks` found them.
#[derive(Debug, Default)]
pub struct ShardBlocks {
    /// Readable blocks in id order, each claim once.
    pub blocks: Vec<SealedBlock>,
    /// The file and page layout of each block in `blocks`, same order.
    pub files: Vec<(std::path::PathBuf, Layout)>,
    /// Blocks that failed to read, by the id their file name gives, with
    /// the reason. Their files stay where they are.
    pub corrupt: Vec<(BlockId, String)>,
    /// The highest block number any file uses, readable or not. New blocks
    /// are numbered past it so a corrupt file is never overwritten.
    pub newest_local: Option<u64>,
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
pub fn load_shard_blocks(root: &Path, shard: u16) -> io::Result<ShardBlocks> {
    let dir = root.join("shards").join(shard.to_string()).join("blocks");
    let mut out = ShardBlocks::default();
    if !dir.exists() {
        return Ok(out);
    }
    let mut blocks = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let text = name.to_string_lossy();
        if !text.ends_with(".blk") {
            continue;
        }
        let named = local_from_name(&text);
        match read_block_with_layout(&entry.path()) {
            Ok(block) => {
                out.newest_local = out.newest_local.max(Some(block.0.id().local)).max(named);
                blocks.push((entry.path(), block));
            }
            Err(err) => {
                out.newest_local = out.newest_local.max(named);
                let local = named.unwrap_or(u64::MAX);
                out.corrupt
                    .push((BlockId { shard, local }, format!("{text}: {err}")));
            }
        }
    }
    out.corrupt.sort_by_key(|(id, _)| *id);
    blocks.sort_by_key(|(_, (block, _))| block.id().local);
    let mut seen: HashSet<(NodeId, RevisionId)> = HashSet::new();
    let mut kept = Vec::with_capacity(blocks.len());
    for (path, (block, layout)) in blocks.into_iter().rev() {
        let decoded = block.decoded();
        let fresh = decoded
            .claims()
            .iter()
            .filter(|claim| !seen.contains(&claim.residence_key()))
            .count();
        if fresh == 0 && !decoded.is_empty() {
            crate::fsio::remove_file(&path)?;
            continue;
        }
        let (block, layout) = if fresh == decoded.len() {
            (block, layout)
        } else {
            let claims = decoded
                .claims()
                .iter()
                .filter(|claim| !seen.contains(&claim.residence_key()))
                .cloned()
                .collect();
            let trimmed = SealedBlock::seal(block.id().shard, block.id().local, claims);
            // The file must hold what memory holds: an evicted block is
            // read back from it (D-050-51). The claims dropped here are
            // durable in a newer block, so rewriting in place loses none.
            let layout = write_block_in(root, &trimmed)?;
            (trimmed, layout)
        };
        seen.extend(
            block
                .decoded()
                .claims()
                .iter()
                .map(|claim| claim.residence_key()),
        );
        kept.push((path, block, layout));
    }
    kept.reverse();
    for (path, block, layout) in kept {
        out.files.push((path, layout));
        out.blocks.push(block);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::Claim;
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
}
