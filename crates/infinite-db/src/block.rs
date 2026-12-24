//! One sealed block. Claims are laid out in chart-key order, then `(id, revision)`.
//!
//! A block of ordinary claims stays in id order, because those claims have no
//! chart key. Place claims in the same block are ordered by their key bytes,
//! after every ordinary claim (an empty key sorts first). Point reads binary
//! search the ordinary run; place claims carry a small sorted
//! `(id, revision) → offset` table of their own.
//!
//! A block's claims are evictable once the block is durable (D-050-51).
//! [`SealedBlock`] is a shared handle: the decoded claims either stay pinned
//! in the handle or leave memory. An evicted block is read back a page at a
//! time: the handle keeps a [`Layout`], one small row per page of about
//! [`PAGE_BYTES`] of the file, with the page's first key, its byte range and
//! a checksum. A point read decodes one page, not the block, and the
//! database's [`BlockCache`] keeps decoded pages under a byte budget. A
//! reader holds an `Arc` to the claims it got, so eviction never changes what
//! a reader sees. A block that compaction replaces is pinned in its handle
//! before its file is deleted, so a view loaded before the compaction still
//! reads it.
//!
//! There is no per-block id filter in memory: each revision's metadata in the
//! shard view names the block that holds it (D-050-51). The block file still
//! stores the sorted id list, which decode checks against the claims.

use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use arc_swap::ArcSwapOption;

use crate::block_cache::BlockCache;
use crate::claim::{Claim, Endpoint};
use crate::ids::{NodeId, RevisionId};
use crate::sealed::FileCipher;
use crate::sidecar::{Reader, revision_bytes};

/// Encoded bytes a page aims for. A page ends at the first record past it,
/// so a page holds at least one claim.
pub const PAGE_BYTES: usize = 16 * 1024;

/// One page of a block file: a run of consecutive claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageRef {
    /// The first claim's `(id, revision)`.
    pub first: (NodeId, RevisionId),
    /// The first claim's offset in the block.
    pub start: u32,
    pub count: u32,
    /// Byte range of the page's length-prefixed records in the file.
    pub offset: u64,
    pub len: u32,
    /// The first 16 bytes of the BLAKE3 hash of those bytes, taken when the
    /// block was written or opened, so a page read back is checked without
    /// the whole-file checksum.
    pub sum: [u8; 16],
    /// Zero for a plain page. Otherwise the page is LZ4-compressed and this
    /// is the length of its records once decompressed (block format 7,
    /// D-050-63).
    pub raw_len: u32,
}

/// Where each page of a block file sits. Ordinary pages come first, in
/// `(id, revision)` order; place pages after them never mix the two.
#[derive(Debug, Clone, Default)]
pub struct Layout {
    pub pages: Box<[PageRef]>,
    /// Pages before this index hold ordinary claims.
    pub ordinary_pages: usize,
    /// Place claims by `(id, revision)`, with their offsets in the block.
    places: Box<[(NodeId, RevisionId, u32)]>,
    /// Opens the pages of an encrypted block (D-050-91).
    pub(crate) cipher: Option<FileCipher>,
}

impl Layout {
    /// Cut `block`'s claims into pages. `spans[i]` is the byte offset and
    /// length (prefix included) of claim `i`'s record in `file`.
    pub fn build(block: &DecodedBlock, spans: &[(u64, u32)], file: &[u8]) -> Self {
        let mut pages = Vec::new();
        let mut ordinary_pages = 0;
        for run in page_runs(block, spans) {
            let hash = blake3::hash(&file[run.bytes.clone()]);
            let mut sum = [0u8; 16];
            sum.copy_from_slice(&hash.as_bytes()[..16]);
            let claim = &block.claims[run.claims.start];
            pages.push(PageRef {
                first: (claim.id(), claim.revision()),
                start: run.claims.start as u32,
                count: run.claims.len() as u32,
                offset: run.bytes.start as u64,
                len: run.bytes.len() as u32,
                sum,
                raw_len: 0,
            });
            if run.claims.end <= block.place_from {
                ordinary_pages = pages.len();
            }
        }
        Self {
            pages: pages.into_boxed_slice(),
            ordinary_pages,
            places: block.places.clone(),
            cipher: None,
        }
    }

    /// The layout of a compressed block: `pages` gives each page's first
    /// claim, claim count, and the file range of its compressed bytes, with
    /// its decompressed length.
    pub fn from_pages(block: &DecodedBlock, pages: &[CompressedPage], file: &[u8]) -> Self {
        Self::from_pages_with(block, pages, |page| {
            let at = page.offset as usize;
            let hash = blake3::hash(&file[at..at + page.len as usize]);
            let mut sum = [0u8; 16];
            sum.copy_from_slice(&hash.as_bytes()[..16]);
            sum
        })
    }

    /// The layout of an encrypted block, whose pages carry their own check.
    pub(crate) fn sealed(
        block: &DecodedBlock,
        pages: &[CompressedPage],
        cipher: FileCipher,
    ) -> Self {
        Self {
            cipher: Some(cipher),
            ..Self::from_pages_with(block, pages, |_| [0; 16])
        }
    }

    fn from_pages_with(
        block: &DecodedBlock,
        pages: &[CompressedPage],
        sum: impl Fn(&CompressedPage) -> [u8; 16],
    ) -> Self {
        let mut out = Vec::with_capacity(pages.len());
        let mut ordinary_pages = 0;
        for page in pages {
            let claim = &block.claims[page.start as usize];
            out.push(PageRef {
                first: (claim.id(), claim.revision()),
                start: page.start,
                count: page.count,
                offset: page.offset,
                len: page.len,
                sum: sum(page),
                raw_len: page.raw_len,
            });
            if (page.start + page.count) as usize <= block.place_from {
                ordinary_pages = out.len();
            }
        }
        Self {
            pages: out.into_boxed_slice(),
            ordinary_pages,
            places: block.places.clone(),
            cipher: None,
        }
    }

    /// As a catalogue keeps it (D-050-88).
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(self.pages.len() as u32).to_le_bytes());
        for page in &self.pages {
            out.extend_from_slice(&page.first.0.raw().to_le_bytes());
            out.extend_from_slice(&revision_bytes(page.first.1));
            out.extend_from_slice(&page.start.to_le_bytes());
            out.extend_from_slice(&page.count.to_le_bytes());
            out.extend_from_slice(&page.offset.to_le_bytes());
            out.extend_from_slice(&page.len.to_le_bytes());
            out.extend_from_slice(&page.sum);
            out.extend_from_slice(&page.raw_len.to_le_bytes());
        }
        out.extend_from_slice(&(self.ordinary_pages as u32).to_le_bytes());
        out.extend_from_slice(&(self.places.len() as u32).to_le_bytes());
        for (id, revision, at) in &self.places {
            out.extend_from_slice(&id.raw().to_le_bytes());
            out.extend_from_slice(&revision_bytes(*revision));
            out.extend_from_slice(&at.to_le_bytes());
        }
        out
    }

    pub(crate) fn decode(bytes: &[u8], cipher: Option<FileCipher>) -> std::io::Result<Self> {
        let mut from = Reader(bytes);
        let mut pages = Vec::new();
        for _ in 0..from.u32()? {
            pages.push(PageRef {
                first: (
                    NodeId::from_raw(u128::from_le_bytes(from.array()?)),
                    from.revision()?,
                ),
                start: from.u32()?,
                count: from.u32()?,
                offset: from.u64()?,
                len: from.u32()?,
                sum: from.array()?,
                raw_len: from.u32()?,
            });
        }
        let ordinary_pages = from.u32()? as usize;
        let mut places = Vec::new();
        for _ in 0..from.u32()? {
            let id = NodeId::from_raw(u128::from_le_bytes(from.array()?));
            places.push((id, from.revision()?, from.u32()?));
        }
        from.end()?;
        Ok(Self {
            pages: pages.into_boxed_slice(),
            ordinary_pages,
            places: places.into_boxed_slice(),
            cipher,
        })
    }

    /// The page holding claim number `at`.
    fn page_at(&self, at: u32) -> usize {
        self.pages.partition_point(|page| page.start <= at) - 1
    }

    /// The page that would hold `(id, revision)`, if any.
    pub fn page_of(&self, id: NodeId, revision: RevisionId) -> Option<usize> {
        if let Ok(at) = self
            .places
            .binary_search_by(|(pid, prev, _)| (*pid, *prev).cmp(&(id, revision)))
        {
            return Some(self.page_at(self.places[at].2));
        }
        let ordinary = &self.pages[..self.ordinary_pages];
        let after = ordinary.partition_point(|page| page.first <= (id, revision));
        after.checked_sub(1)
    }

    /// Every page that may hold a revision of `id`.
    pub fn pages_of(&self, id: NodeId) -> Vec<usize> {
        let ordinary = &self.pages[..self.ordinary_pages];
        let lo = ordinary
            .partition_point(|page| page.first.0 < id)
            .saturating_sub(1);
        let hi = ordinary.partition_point(|page| page.first.0 <= id);
        let mut out: Vec<usize> = (lo..hi).collect();
        let pstart = self.places.partition_point(|(pid, _, _)| *pid < id);
        for (_, _, at) in self.places[pstart..]
            .iter()
            .take_while(|(pid, _, _)| *pid == id)
        {
            out.push(self.page_at(*at));
        }
        out.sort_unstable();
        out.dedup();
        out
    }
}

/// The claims of one page, and the bytes of their records.
pub(crate) struct PageRun {
    pub(crate) claims: Range<usize>,
    pub(crate) bytes: Range<usize>,
}

/// Cut `block`'s claims into pages. `spans[i]` is the byte offset and length
/// (prefix included) of claim `i`'s record, one after another.
pub(crate) fn page_runs(block: &DecodedBlock, spans: &[(u64, u32)]) -> Vec<PageRun> {
    debug_assert_eq!(spans.len(), block.len());
    let mut runs = Vec::new();
    let mut start = 0usize;
    while start < block.len() {
        let limit = if start < block.place_from {
            block.place_from
        } else {
            block.len()
        };
        let mut end = start;
        let mut bytes = 0usize;
        while end < limit && (end == start || bytes < PAGE_BYTES) {
            bytes += spans[end].1 as usize;
            end += 1;
        }
        let from = spans[start].0 as usize;
        let to = spans[end - 1].0 as usize + spans[end - 1].1 as usize;
        runs.push(PageRun {
            claims: start..end,
            bytes: from..to,
        });
        start = end;
    }
    runs
}

/// Where one compressed page sits in a block file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressedPage {
    pub start: u32,
    pub count: u32,
    pub offset: u64,
    pub len: u32,
    pub raw_len: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockId {
    pub shard: u16,
    pub local: u64,
}

/// A block's claims, decoded, with the tables point reads search.
#[derive(Debug)]
pub struct DecodedBlock {
    claims: Box<[Claim]>,
    /// Claims before this offset are ordinary and in `(id, revision)` order.
    place_from: usize,
    /// Place claims by `(id, revision)`, with their offsets.
    places: Box<[(NodeId, RevisionId, u32)]>,
    /// Estimated heap bytes of the decoded claims.
    bytes: u64,
}

impl DecodedBlock {
    /// Sort `claims` into block order and build the lookup tables.
    pub fn new(mut claims: Vec<Claim>) -> Self {
        claims.sort_by(block_order);
        Self::of_sorted(claims)
    }

    /// [`Self::new`] of claims that should be in block order already, as a
    /// block file has them. Gives them back if they are not.
    pub(crate) fn from_ordered(claims: Vec<Claim>) -> Result<Self, Vec<Claim>> {
        if claims.is_sorted_by(|a, b| block_order(a, b).is_le()) {
            Ok(Self::of_sorted(claims))
        } else {
            Err(claims)
        }
    }

    fn of_sorted(claims: Vec<Claim>) -> Self {
        let place_from = claims.partition_point(|claim| chart_key(claim).is_empty());
        let mut places: Vec<(NodeId, RevisionId, u32)> = claims[place_from..]
            .iter()
            .enumerate()
            .map(|(at, claim)| {
                let at = u32::try_from(place_from + at).expect("a block holds under 2^32 claims");
                (claim.id(), claim.revision(), at)
            })
            .collect();
        places.sort_unstable();
        let bytes = claims.iter().map(approx_claim_bytes).sum::<u64>()
            + (claims.len() * std::mem::size_of::<Claim>()) as u64
            + (places.len() * std::mem::size_of::<(NodeId, RevisionId, u32)>()) as u64;
        Self {
            claims: claims.into_boxed_slice(),
            place_from,
            places: places.into_boxed_slice(),
            bytes,
        }
    }

    /// Every claim, in block order.
    pub fn claims(&self) -> &[Claim] {
        &self.claims
    }

    pub fn len(&self) -> usize {
        self.claims.len()
    }

    pub fn is_empty(&self) -> bool {
        self.claims.is_empty()
    }

    /// Estimated heap bytes; the block cache charges this.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Every revision of `id` in this block, revision order within each run
    /// (ordinary claims first, then place claims).
    pub fn of_id(&self, id: NodeId) -> impl Iterator<Item = &Claim> + '_ {
        let ordinary = &self.claims[..self.place_from];
        let start = ordinary.partition_point(|claim| claim.id() < id);
        let end = start + ordinary[start..].partition_point(|claim| claim.id() == id);
        let pstart = self.places.partition_point(|(pid, _, _)| *pid < id);
        let pend = pstart + self.places[pstart..].partition_point(|(pid, _, _)| *pid == id);
        ordinary[start..end].iter().chain(
            self.places[pstart..pend]
                .iter()
                .map(|(_, _, at)| &self.claims[*at as usize]),
        )
    }

    /// The claim `(id, revision)`, if this block holds it.
    pub fn find(&self, id: NodeId, revision: RevisionId) -> Option<&Claim> {
        let ordinary = &self.claims[..self.place_from];
        if let Ok(at) =
            ordinary.binary_search_by(|claim| (claim.id(), claim.revision()).cmp(&(id, revision)))
        {
            return Some(&ordinary[at]);
        }
        self.places
            .binary_search_by(|(pid, prev, _)| (*pid, *prev).cmp(&(id, revision)))
            .ok()
            .map(|at| &self.claims[self.places[at].2 as usize])
    }
}

/// A rough heap size for one decoded claim: the shared body, its endpoint
/// slice, payload and tag map. The cache budget is in these units.
pub fn approx_claim_bytes(claim: &Claim) -> u64 {
    const BODY: u64 = Claim::BODY_BYTES as u64;
    const ENDPOINT: u64 = std::mem::size_of::<Endpoint>() as u64;
    const TAG_LIST: u64 = 64;
    const TAG_ENTRY: u64 = 16;
    let tags = if claim.tags().is_empty() {
        0
    } else {
        TAG_LIST + TAG_ENTRY * claim.tags().len() as u64
    };
    let endpoints = if claim.endpoints().is_empty() {
        0
    } else {
        16 + ENDPOINT * claim.endpoints().len() as u64
    };
    let payload = if claim.payload().is_empty() {
        0
    } else {
        16 + claim.payload().len() as u64
    };
    BODY + tags + endpoints + payload
}

/// Where an evictable block's bytes live.
struct Store {
    path: PathBuf,
    layout: Layout,
    cache: Arc<BlockCache>,
}

struct Inner {
    id: BlockId,
    len: usize,
    /// Set once the block file is durable. Until then (and for a block
    /// that never gets a file, such as one built in a test) the claims
    /// stay pinned.
    store: OnceLock<Store>,
    /// Lock-free: a pinned read is one atomic load, so the commit path
    /// takes no lock here (INV-WRITE-LOCAL).
    pinned: ArcSwapOption<DecodedBlock>,
}

/// A shared handle to one sealed block. Cloning it is a refcount bump.
#[derive(Clone)]
pub struct SealedBlock(Arc<Inner>);

impl std::fmt::Debug for SealedBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedBlock")
            .field("id", &self.0.id)
            .field("len", &self.0.len)
            .field("pinned", &self.is_pinned())
            .finish()
    }
}

impl SealedBlock {
    /// A block over `claims`, pinned in memory until [`Self::make_evictable`].
    pub fn seal(shard: u16, local: u64, claims: Vec<Claim>) -> Self {
        Self::from_decoded(
            BlockId { shard, local },
            Arc::new(DecodedBlock::new(claims)),
        )
    }

    pub fn from_decoded(id: BlockId, decoded: Arc<DecodedBlock>) -> Self {
        Self(Arc::new(Inner {
            id,
            len: decoded.len(),
            store: OnceLock::new(),
            pinned: ArcSwapOption::new(Some(decoded)),
        }))
    }

    /// A block of `len` claims that is only in its file (D-050-88).
    pub(crate) fn stored(
        id: BlockId,
        len: usize,
        path: PathBuf,
        layout: Layout,
        cache: &Arc<BlockCache>,
    ) -> Self {
        let store = Store {
            path,
            layout,
            cache: Arc::clone(cache),
        };
        Self(Arc::new(Inner {
            id,
            len,
            store: OnceLock::from(store),
            pinned: ArcSwapOption::empty(),
        }))
    }

    /// Where its pages are in its file, once it has one.
    pub(crate) fn layout(&self) -> Option<&Layout> {
        Some(&self.0.store.get()?.layout)
    }

    pub fn id(&self) -> BlockId {
        self.0.id
    }

    /// Claims in the block. Known without decoding it.
    pub fn len(&self) -> usize {
        self.0.len
    }

    pub fn is_empty(&self) -> bool {
        self.0.len == 0
    }

    /// Whether the decoded claims are held by this handle (not the cache).
    pub fn is_pinned(&self) -> bool {
        self.0.pinned.load().is_some()
    }

    /// Every claim of the block, decoded. A pinned block answers from
    /// memory; an evicted one reads its whole file and decodes it without
    /// caching it, so a scan does not push hot pages out of the cache.
    ///
    /// # Panics
    ///
    /// When an evicted block's file can no longer be read. Block files are
    /// immutable, checksummed, and deleted only after every handle to them
    /// is pinned, so this means the file was changed or removed outside the
    /// database. Answering without the block would report its claims as
    /// absent, which is worse than stopping (D-050-51).
    pub fn decoded(&self) -> Arc<DecodedBlock> {
        if let Some(pinned) = self.0.pinned.load_full() {
            return pinned;
        }
        let store = self.store();
        match crate::block_codec::read_stored(&store.path, self.0.id, &store.layout) {
            Ok(decoded) => Arc::new(decoded),
            Err(err) => self.unreadable(&err),
        }
    }

    /// The claim `(id, revision)`, if this block holds it. An evicted
    /// block decodes one page.
    pub fn find(&self, id: NodeId, revision: RevisionId) -> Option<Claim> {
        if let Some(pinned) = self.0.pinned.load_full() {
            return pinned.find(id, revision).cloned();
        }
        let page = self.store().layout.page_of(id, revision)?;
        self.page(page)
            .iter()
            .find(|claim| claim.id() == id && claim.revision() == revision)
            .cloned()
    }

    /// Every revision of `id` in this block.
    pub fn of_id(&self, id: NodeId) -> Vec<Claim> {
        if let Some(pinned) = self.0.pinned.load_full() {
            return pinned.of_id(id).cloned().collect();
        }
        let mut out = Vec::new();
        for page in self.store().layout.pages_of(id) {
            out.extend(
                self.page(page)
                    .iter()
                    .filter(|claim| claim.id() == id)
                    .cloned(),
            );
        }
        out
    }

    /// The claims for `keys`, by slot: `out[slot]` is filled for each
    /// `(slot, id, revision)` this block holds. Each page is decoded once.
    pub fn find_many(&self, keys: &[(usize, NodeId, RevisionId)], out: &mut [Option<Claim>]) {
        if let Some(pinned) = self.0.pinned.load_full() {
            for (slot, id, revision) in keys {
                out[*slot] = pinned.find(*id, *revision).cloned();
            }
            return;
        }
        let layout = &self.store().layout;
        let mut paged: Vec<(usize, usize)> = keys
            .iter()
            .enumerate()
            .filter_map(|(at, (_, id, revision))| Some((layout.page_of(*id, *revision)?, at)))
            .collect();
        paged.sort_unstable();
        for group in paged.chunk_by(|left, right| left.0 == right.0) {
            let page = self.page(group[0].0);
            for (_, at) in group {
                let (slot, id, revision) = keys[*at];
                out[slot] = page
                    .iter()
                    .find(|claim| claim.id() == id && claim.revision() == revision)
                    .cloned();
            }
        }
    }

    /// Whether the pages that hold `keys` can be read. They are in the cache
    /// afterwards, if it has room.
    pub(crate) fn can_read(&self, keys: &[(NodeId, RevisionId)]) -> bool {
        if self.is_pinned() {
            return true;
        }
        let layout = &self.store().layout;
        let pages = keys.iter().filter_map(|key| layout.page_of(key.0, key.1));
        let pages: std::collections::BTreeSet<usize> = pages.collect();
        pages.into_iter().all(|page| self.try_page(page).is_ok())
    }

    fn store(&self) -> &Store {
        self.0.store.get().expect("an unpinned block has a store")
    }

    fn page(&self, page: usize) -> Arc<[Claim]> {
        self.try_page(page)
            .unwrap_or_else(|err| self.unreadable(&err))
    }

    fn try_page(&self, page: usize) -> std::io::Result<Arc<[Claim]>> {
        let store = self.store();
        let at = &store.layout.pages[page];
        store.cache.get_or_load((self.0.id, page as u32), || {
            crate::block_codec::read_page_with(&store.path, at, store.layout.cipher.as_ref())
        })
    }

    /// Reading on would call a stored claim absent. Without its catalogue
    /// the next open reads the whole block, finds what this read found and
    /// sets the block aside (D-050-88).
    fn unreadable(&self, err: &std::io::Error) -> ! {
        let _ = std::fs::remove_file(self.store().path.with_extension("cat"));
        panic!(
            "sealed block {:?} at {} could not be read back after eviction: {err}",
            self.0.id,
            self.store().path.display()
        )
    }

    /// The durable file at `path`, laid out as `layout`, now holds this
    /// block, so its decoded claims may leave memory. A bounded cache gets
    /// the block's pages warm and may drop them; with an unbounded cache
    /// the claims stay pinned here and the cache only counts them.
    pub fn make_evictable(&self, path: PathBuf, layout: Layout, cache: &Arc<BlockCache>) {
        if self.0.store.get().is_some() {
            return;
        }
        // Only the shard's I/O thread calls this, once per block, so the
        // load and the store below do not race another writer.
        let decoded = self.0.pinned.load_full();
        if let Some(decoded) = &decoded {
            if cache.is_bounded() {
                for (page, at) in layout.pages.iter().enumerate() {
                    let start = at.start as usize;
                    let claims: Arc<[Claim]> =
                        Arc::from(&decoded.claims()[start..start + at.count as usize]);
                    cache.insert((self.0.id, page as u32), claims);
                }
            } else {
                cache.note_pinned(decoded.bytes());
            }
        }
        let _ = self.0.store.set(Store {
            path,
            layout,
            cache: Arc::clone(cache),
        });
        if decoded.is_some() && cache.is_bounded() {
            self.0.pinned.store(None);
        }
    }

    /// Hold the decoded claims in this handle again, reading them back if
    /// they were evicted. Compaction pins a block before deleting its file,
    /// so views that still name the block keep reading it.
    pub fn pin(&self) -> Arc<DecodedBlock> {
        let decoded = self.decoded();
        if self.0.pinned.load().is_none() {
            self.0.pinned.store(Some(Arc::clone(&decoded)));
            if let Some(store) = self.0.store.get() {
                for page in 0..store.layout.pages.len() {
                    store.cache.forget((self.0.id, page as u32));
                }
            }
        }
        decoded
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(store) = self.store.get() {
            if let Some(decoded) = self.pinned.load().as_ref() {
                if !store.cache.is_bounded() {
                    store.cache.note_unpinned(decoded.bytes());
                }
            }
        }
    }
}

/// The order of claims in a block: by place key, id, then revision.
fn block_order(left: &Claim, right: &Claim) -> std::cmp::Ordering {
    chart_key(left)
        .cmp(chart_key(right))
        .then_with(|| left.id().cmp(&right.id()))
        .then_with(|| left.revision().cmp(&right.revision()))
}

/// Place claims sort by their key bytes. Every other claim has an empty key,
/// so a block with no places stays in `(id, revision)` order.
///
/// Either spelling of `place` counts, whatever the database's
/// `SystemKindNames`: this only orders claims inside a block, so a user
/// kind spelled `place` sorting by its payload changes no answer
/// (D-050-61).
fn chart_key(claim: &Claim) -> &[u8] {
    if crate::kind::SystemKindNames::BareAndPrefixed
        .is(claim.kind().as_str(), crate::kind::SystemKind::Place)
    {
        claim.payload()
    } else {
        b""
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SpaceId;
    use crate::kind::{KIND_PLACE, Kind};

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    fn place(id: u128, seq: u64, key: u8) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new(KIND_PLACE),
        )
        .with_payload(vec![key])
    }

    #[test]
    fn an_evicted_block_reads_page_by_page_like_a_pinned_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut claims = Vec::new();
        for id in 0..300u128 {
            for rev in 0..2u64 {
                claims.push(claim(id, id as u64 * 10 + rev).with_payload(vec![id as u8; 700]));
            }
        }
        for n in 0..90u128 {
            claims.push(place(n * 7, 9_000 + n as u64, (n % 250) as u8));
        }
        let pinned = SealedBlock::seal(0, 1, claims.clone());
        let path = dir.path().join("b.blk");
        let layout = crate::block_codec::write_block(&path, &pinned).unwrap();
        assert!(layout.pages.len() > 4, "{} pages", layout.pages.len());
        assert!(layout.ordinary_pages < layout.pages.len());
        let evicted = SealedBlock::seal(0, 1, claims.clone());
        let cache = Arc::new(BlockCache::new(Some(0)));
        evicted.make_evictable(path, layout, &cache);
        assert!(!evicted.is_pinned());
        for claim in &claims {
            assert_eq!(
                evicted.find(claim.id(), claim.revision()).as_ref(),
                Some(claim)
            );
        }
        assert!(
            evicted
                .find(NodeId::from_raw(5), RevisionId::legacy(7))
                .is_none()
        );
        for id in [0u128, 7, 140, 299, 300, 623] {
            let id = NodeId::from_raw(id);
            let mut left = evicted.of_id(id);
            let mut right = pinned.of_id(id);
            left.sort_by_key(Claim::revision);
            right.sort_by_key(Claim::revision);
            assert_eq!(left, right, "{id:?}");
        }
        let keys: Vec<(usize, NodeId, RevisionId)> = claims
            .iter()
            .enumerate()
            .rev()
            .map(|(at, claim)| (at, claim.id(), claim.revision()))
            .collect();
        let mut found = vec![None; claims.len()];
        evicted.find_many(&keys, &mut found);
        assert!(
            found
                .iter()
                .zip(&claims)
                .all(|(got, want)| got.as_ref() == Some(want))
        );
        assert_eq!(evicted.decoded().claims(), pinned.decoded().claims());
        assert!(cache.stats().misses > 0);
    }

    #[test]
    fn point_reads_find_ordinary_and_place_claims() {
        let mut claims = Vec::new();
        for id in 0..200u128 {
            claims.push(claim(id * 3, id as u64 + 1));
            claims.push(claim(id * 3, id as u64 + 1000));
        }
        claims.push(place(7, 5005, 9));
        claims.push(place(3, 5006, 1));
        claims.push(place(3, 5002, 200));
        let decoded = DecodedBlock::new(claims.clone());
        for claim in &claims {
            assert_eq!(decoded.find(claim.id(), claim.revision()), Some(claim));
        }
        assert!(
            decoded
                .find(NodeId::from_raw(1), RevisionId::legacy(1))
                .is_none()
        );
        let three: Vec<_> = decoded.of_id(NodeId::from_raw(3)).cloned().collect();
        let mut expected: Vec<_> = claims
            .iter()
            .filter(|claim| claim.id() == NodeId::from_raw(3))
            .cloned()
            .collect();
        let mut got = three.clone();
        got.sort_by_key(Claim::revision);
        expected.sort_by_key(Claim::revision);
        assert_eq!(got, expected);
        assert_eq!(decoded.of_id(NodeId::from_raw(4)).count(), 0);
    }
}
