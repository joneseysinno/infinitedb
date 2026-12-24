//! One shard's sealed blocks and live tail, published together.
//!
//! Readers load an `Arc`. New tail claims are appended as their own segment,
//! sharing the previous block list and maps.
//!
//! The view keeps no claim bodies for sealed claims (D-050-51). Each id's
//! revision list says, per revision, which block holds it, so a point read
//! goes straight to one block and binary searches it, and a sealed block's
//! decoded claims can leave memory. Seal moves the tail's revisions to the
//! new block in place; only open and compaction derive the maps from every
//! claim.

use std::collections::HashMap;
use std::sync::Arc;

use imbl::{HashMap as ImblMap, HashSet as ImblSet, Vector as ImblVector};

use arc_swap::ArcSwap;

use crate::index::runs::{
    EntryKey, KeyMeaning, KeyRun, KeyRuns, KeySpill, ever_key, live_key, meaning, push_key_run,
    tag_key,
};

use crate::block::SealedBlock;
use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::index_recipe::Select;
use crate::kind::Kind;
use crate::tags::TagId;

/// Latest-live tag key. Kind is a filter after lookup (D-050-22).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TagIndexKey {
    pub scope: SpaceId,
    pub tag: TagId,
    pub value: u64,
}

type TailIdMap = Arc<HashMap<NodeId, Vec<u32>>>;

/// [`RevisionMeta::block`] for a revision still in the live tail.
pub const IN_TAIL: u64 = u64::MAX;

/// One stored revision without its payload. Sealed latest reads walk this list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevisionMeta {
    pub revision: RevisionId,
    pub session: SessionId,
    pub tombstone: bool,
    pub scope: SpaceId,
    pub kind: Kind,
    /// The local number of the block that holds this revision, or
    /// [`IN_TAIL`]. This is the shard's id → block index (D-050-51).
    pub block: u64,
    /// The revision's tags, so tag reads and the latest-tag index need no
    /// claim body. `None` when it has none.
    pub tags: Option<Arc<[(TagId, u64)]>>,
}

/// One id's revision metadata, oldest first.
///
/// Most ids have a handful of revisions, and an `imbl::Vector` costs a full
/// chunk even for one row (see `index::shared_vec`), so a short history is a
/// plain `Vec`: a write copies it, but it is short. Past
/// [`RevisionList::SPILL`] rows it moves to an `imbl::Vector`, where an
/// append shares the rest of the history with earlier views. That keeps a
/// commit to a hot id from copying its whole history (audit M9) without
/// paying a chunk per id.
#[derive(Clone, Debug, Default)]
pub struct RevisionList(Arc<Rows>);

/// Behind one `Arc`, so a map value stays one pointer wide.
#[derive(Clone, Debug)]
enum Rows {
    Short(Vec<RevisionMeta>),
    /// Boxed: an `imbl::Vector` is several words wide, and every short
    /// list would pay for it.
    Long(Box<ImblVector<RevisionMeta>>),
}

impl Default for Rows {
    fn default() -> Self {
        Self::Short(Vec::new())
    }
}

impl RevisionList {
    /// Rows at which a history moves to a persistent vector.
    pub const SPILL: usize = 64;

    pub fn len(&self) -> usize {
        match &*self.0 {
            Rows::Short(rows) => rows.len(),
            Rows::Long(rows) => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn last(&self) -> Option<&RevisionMeta> {
        match &*self.0 {
            Rows::Short(rows) => rows.last(),
            Rows::Long(rows) => rows.last(),
        }
    }

    pub fn iter(&self) -> RevisionIter<'_> {
        match &*self.0 {
            Rows::Short(rows) => RevisionIter::Short(rows.iter()),
            Rows::Long(rows) => RevisionIter::Long(rows.iter()),
        }
    }

    /// Rows before the first one newer than `revision`.
    fn rows_through(&self, revision: RevisionId) -> usize {
        match &*self.0 {
            Rows::Short(rows) => rows.partition_point(|meta| meta.revision <= revision),
            Rows::Long(rows) => rows
                .binary_search_by(|meta| {
                    // Never equal, so the answer is where the rows change over.
                    if meta.revision <= revision {
                        std::cmp::Ordering::Less
                    } else {
                        std::cmp::Ordering::Greater
                    }
                })
                .unwrap_or_else(|at| at),
        }
    }

    /// Where `revision` is. The rows are in revision order, so this is a
    /// binary search: sealing a hot id looks up each of its revisions, and a
    /// scan made that quadratic (D-050-72).
    fn position(&self, revision: RevisionId) -> Option<usize> {
        let at = self.rows_through(revision).checked_sub(1)?;
        (self.get(at)?.revision == revision).then_some(at)
    }

    fn get(&self, at: usize) -> Option<&RevisionMeta> {
        match &*self.0 {
            Rows::Short(rows) => rows.get(at),
            Rows::Long(rows) => rows.get(at),
        }
    }

    /// Point `revision` at block `block`. Seal calls this for each claim
    /// it moves out of the tail. Returns whether the revision was found.
    pub fn relocate(&mut self, revision: RevisionId, block: u64) -> bool {
        let Some(at) = self.position(revision) else {
            return false;
        };
        let meta = match Arc::make_mut(&mut self.0) {
            Rows::Short(rows) => rows.get_mut(at),
            Rows::Long(rows) => rows.get_mut(at),
        };
        meta.map(|meta| meta.block = block).is_some()
    }

    /// The row for `revision`.
    pub fn find(&self, revision: RevisionId) -> Option<&RevisionMeta> {
        self.get(self.position(revision)?)
    }

    /// Adds a row in revision order. A claim stamped before the newest row
    /// but committed after it goes where its stamp says (D-050-33).
    pub fn insert(&mut self, meta: RevisionMeta) {
        let at = self.rows_through(meta.revision);
        if at == self.len() {
            self.push_back(meta);
            return;
        }
        match Arc::make_mut(&mut self.0) {
            Rows::Short(rows) => rows.insert(at, meta),
            Rows::Long(rows) => rows.insert(at, meta),
        }
    }

    /// Appends a row. A short list shared with a published view is copied
    /// (it is short); a long one clones in O(1) and shares its chunks.
    /// `meta` must not be older than the last row; see [`Self::insert`].
    pub fn push_back(&mut self, meta: RevisionMeta) {
        let rows = Arc::make_mut(&mut self.0);
        match rows {
            Rows::Short(short) if short.len() < Self::SPILL => {
                // Exact growth: a default push reserves four rows, and most
                // ids keep one.
                short.reserve_exact(1);
                short.push(meta);
            }
            Rows::Short(short) => {
                let mut long: ImblVector<RevisionMeta> = short.drain(..).collect();
                long.push_back(meta);
                *rows = Rows::Long(Box::new(long));
            }
            Rows::Long(long) => long.push_back(meta),
        }
    }
}

impl FromIterator<RevisionMeta> for RevisionList {
    fn from_iter<I: IntoIterator<Item = RevisionMeta>>(iter: I) -> Self {
        let rows: Vec<RevisionMeta> = iter.into_iter().collect();
        if rows.len() <= Self::SPILL {
            Self(Arc::new(Rows::Short(rows)))
        } else {
            Self(Arc::new(Rows::Long(Box::new(rows.into_iter().collect()))))
        }
    }
}

impl IntoIterator for RevisionList {
    type Item = RevisionMeta;
    type IntoIter = std::vec::IntoIter<RevisionMeta>;

    fn into_iter(self) -> Self::IntoIter {
        match Arc::unwrap_or_clone(self.0) {
            Rows::Short(rows) => rows.into_iter(),
            Rows::Long(rows) => (*rows).into_iter().collect::<Vec<_>>().into_iter(),
        }
    }
}

impl<'a> IntoIterator for &'a RevisionList {
    type Item = &'a RevisionMeta;
    type IntoIter = RevisionIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator over a [`RevisionList`], oldest first; `.rev()` walks newest
/// first.
pub enum RevisionIter<'a> {
    Short(std::slice::Iter<'a, RevisionMeta>),
    Long(imbl::vector::Iter<'a, RevisionMeta, imbl::shared_ptr::DefaultSharedPtr>),
}

impl<'a> Iterator for RevisionIter<'a> {
    type Item = &'a RevisionMeta;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Short(rows) => rows.next(),
            Self::Long(rows) => rows.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Short(rows) => rows.size_hint(),
            Self::Long(rows) => rows.size_hint(),
        }
    }
}

impl DoubleEndedIterator for RevisionIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Short(rows) => rows.next_back(),
            Self::Long(rows) => rows.next_back(),
        }
    }
}

impl ExactSizeIterator for RevisionIter<'_> {}

impl RevisionMeta {
    pub(crate) fn from_claim(claim: &Claim, block: u64) -> Self {
        let tags = if claim.tags().is_empty() {
            None
        } else {
            Some(claim.tags().iter().collect::<Vec<_>>().into())
        };
        Self {
            revision: claim.revision(),
            session: claim.session(),
            tombstone: claim.tombstone(),
            scope: claim.scope(),
            kind: claim.kind().clone(),
            block,
            tags,
        }
    }

    /// The block that holds this revision, if it is sealed.
    pub fn sealed_in(&self) -> Option<u64> {
        (self.block != IN_TAIL).then_some(self.block)
    }

    fn tag_pairs(&self) -> &[(TagId, u64)] {
        self.tags.as_deref().unwrap_or(&[])
    }
}

/// A set of ids that costs one word while it holds one id.
///
/// Most tag index keys name one claim (a step number, a GUID hash), and an
/// `imbl` set allocates a 32-slot node for its first element, about 1.2 KB
/// for one id. That was the largest single holder of heap on the HITOS IFC
/// model (D-050-51). Two to [`IdSet::FEW`] ids are a shared sorted slice;
/// past that, a persistent set.
#[derive(Clone, Debug, Default)]
pub enum IdSet {
    #[default]
    Empty,
    One(NodeId),
    Few(Arc<[NodeId]>),
    Many(ImblSet<NodeId>),
}

impl IdSet {
    pub const FEW: usize = 8;

    pub fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Few(ids) => ids.len(),
            Self::Many(ids) => ids.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, id: &NodeId) -> bool {
        match self {
            Self::Empty => false,
            Self::One(one) => one == id,
            Self::Few(ids) => ids.binary_search(id).is_ok(),
            Self::Many(ids) => ids.contains(id),
        }
    }

    pub fn insert(&mut self, id: NodeId) {
        match self {
            Self::Empty => *self = Self::One(id),
            Self::One(one) => {
                if *one != id {
                    let mut ids = [*one, id];
                    ids.sort_unstable();
                    *self = Self::Few(Arc::from(ids));
                }
            }
            Self::Few(ids) => {
                let Err(at) = ids.binary_search(&id) else {
                    return;
                };
                if ids.len() < Self::FEW {
                    let mut grown = Vec::with_capacity(ids.len() + 1);
                    grown.extend_from_slice(&ids[..at]);
                    grown.push(id);
                    grown.extend_from_slice(&ids[at..]);
                    *self = Self::Few(Arc::from(grown));
                } else {
                    let mut many: ImblSet<NodeId> = ids.iter().copied().collect();
                    many.insert(id);
                    *self = Self::Many(many);
                }
            }
            Self::Many(ids) => {
                ids.insert(id);
            }
        }
    }

    pub fn remove(&mut self, id: &NodeId) {
        match self {
            Self::Empty => {}
            Self::One(one) => {
                if one == id {
                    *self = Self::Empty;
                }
            }
            Self::Few(ids) => {
                let Ok(at) = ids.binary_search(id) else {
                    return;
                };
                let mut left: Vec<NodeId> = ids.to_vec();
                left.remove(at);
                *self = match left.len() {
                    0 => Self::Empty,
                    1 => Self::One(left[0]),
                    _ => Self::Few(Arc::from(left)),
                };
            }
            Self::Many(ids) => {
                ids.remove(id);
                if ids.len() <= Self::FEW {
                    let mut left: Vec<NodeId> = ids.iter().copied().collect();
                    left.sort_unstable();
                    *self = match left.len() {
                        0 => Self::Empty,
                        1 => Self::One(left[0]),
                        _ => Self::Few(Arc::from(left)),
                    };
                }
            }
        }
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = &NodeId> + '_> {
        match self {
            Self::Empty => Box::new(std::iter::empty()),
            Self::One(one) => Box::new(std::iter::once(one)),
            Self::Few(ids) => Box::new(ids.iter()),
            Self::Many(ids) => Box::new(ids.iter()),
        }
    }
}

impl<'a> IntoIterator for &'a IdSet {
    type Item = &'a NodeId;
    type IntoIter = Box<dyn Iterator<Item = &'a NodeId> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[derive(Debug, Clone)]
pub struct ShardView {
    /// Sealed blocks in id order. A handle may or may not hold its decoded
    /// claims; [`SealedBlock::decoded`] reads them back when evicted.
    pub blocks: Arc<[SealedBlock]>,
    /// Append-only unsealed segments. A publish of new claims pushes one.
    pub segments: Arc<[Arc<[Claim]>]>,
    /// Per-segment `NodeId → offsets`. Point fetch does not scan the tail.
    /// Each map is shared so a publish does not clone the whole tail index.
    tail_ids: Arc<[TailIdMap]>,
    /// Leading segments a seal is writing to a block now. No later claim is
    /// merged into them, so they can leave the view as they are (D-050-80).
    frozen: usize,
    /// Latest-live `(scope, TagId, value) → ids`, for the tags `filters` names.
    pub tags: Arc<ImblMap<TagIndexKey, IdSet>>,
    /// The tags and scopes this view's maps hold rows for. A view keeps the
    /// filters it was built under until a full publish or a reindex adopts
    /// the database's current ones, so a read never trusts rows a new
    /// filter has not built yet (D-050-56). Read the scope sets through
    /// [`ShardView::live_in`] and [`ShardView::ids_in`], which scan the
    /// revision rows for a scope the filter leaves out.
    pub filters: Arc<IndexFilters>,
    /// Live ids whose latest revision is in that scope, for the scopes `filters` names.
    pub live_by_scope: Arc<ImblMap<SpaceId, ImblSet<NodeId>>>,
    /// Every id that has ever been written in that scope, for the scopes `filters` names.
    pub ids_by_scope: Arc<ImblMap<SpaceId, ImblSet<NodeId>>>,
    /// Sorted revision metadata for each id, with the block that holds each
    /// revision. The latest revision is the last row.
    /// A short history is a shared `Vec`; a long one is a persistent
    /// vector, so a write to a hot id appends in O(log n) (M9).
    pub revisions: Arc<ImblMap<NodeId, RevisionList>>,
    /// Ids written while this view's filters lag the database's, so a
    /// reindex built off the shard thread can catch up on them (D-050-57).
    touched: Arc<ImblVector<NodeId>>,
    /// Older tag and scope entries, spilled to sorted runs (D-050-60). The
    /// maps above hold only what was added since the last spill.
    key_runs: KeyRuns,
    /// Entries added to the maps since the last spill.
    memory_entries: usize,
}

impl ShardView {
    pub fn empty() -> Self {
        Self {
            blocks: Arc::from([]),
            segments: Arc::from([]),
            tail_ids: Arc::from([]),
            frozen: 0,
            tags: Arc::new(ImblMap::new()),
            filters: Arc::new(IndexFilters::all()),
            live_by_scope: Arc::new(ImblMap::new()),
            ids_by_scope: Arc::new(ImblMap::new()),
            revisions: Arc::new(ImblMap::new()),
            touched: Arc::new(ImblVector::new()),
            key_runs: KeyRuns::default(),
            memory_entries: 0,
        }
    }

    /// Every claim, sealed then tail. Decodes evicted blocks one at a time.
    pub fn claims(&self) -> Vec<Claim> {
        let mut out = Vec::new();
        for block in self.blocks.iter() {
            out.extend(block.decoded().claims().iter().cloned());
        }
        for segment in self.segments.iter() {
            out.extend(segment.iter().cloned());
        }
        out
    }

    pub fn len(&self) -> usize {
        self.blocks.iter().map(SealedBlock::len).sum::<usize>()
            + self
                .segments
                .iter()
                .map(|segment| segment.len())
                .sum::<usize>()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn tail_len(&self) -> usize {
        self.segments.iter().map(|segment| segment.len()).sum()
    }

    /// The latest revision's row for `id`, tombstone or not.
    /// Live ids whose latest revision is in `scope`: the scope set if this
    /// view indexes the scope, else a scan of the revision rows (D-050-57).
    pub fn live_in(&self, scope: SpaceId) -> Vec<NodeId> {
        if self.filters.scopes.contains(&scope) {
            let memory = self.live_by_scope.get(&scope);
            return self.with_runs(
                memory.into_iter().flat_map(|set| set.iter().copied()),
                live_key(scope),
            );
        }
        self.revisions
            .iter()
            .filter_map(move |(id, history)| {
                history
                    .last()
                    .is_some_and(|meta| !meta.tombstone && meta.scope == scope)
                    .then_some(*id)
            })
            .collect()
    }

    /// Every id ever written in `scope`: the scope set if this view indexes
    /// the scope, else a scan of the revision rows (D-050-57).
    pub fn ids_in(&self, scope: SpaceId) -> Vec<NodeId> {
        if self.filters.scopes.contains(&scope) {
            let memory = self.ids_by_scope.get(&scope);
            return self.with_runs(
                memory.into_iter().flat_map(|set| set.iter().copied()),
                ever_key(scope),
            );
        }
        self.revisions
            .iter()
            .filter_map(move |(id, history)| {
                history
                    .iter()
                    .any(|meta| meta.scope == scope)
                    .then_some(*id)
            })
            .collect()
    }

    /// Live ids in `key`'s scope whose latest revision has its tag value,
    /// from the tag index. Callers check the filter first.
    pub fn tag_ids(&self, key: &TagIndexKey) -> Vec<NodeId> {
        let memory = self.tags.get(key);
        self.with_runs(
            memory.into_iter().flat_map(|set| set.iter().copied()),
            tag_key(key.scope, key.tag, key.value),
        )
    }

    /// `memory` plus the run entries under `key` that still hold.
    fn with_runs(&self, memory: impl Iterator<Item = NodeId>, key: EntryKey) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = memory.collect();
        if self.key_runs.is_empty() {
            return ids;
        }
        for run in self.key_runs.iter() {
            ids.extend(
                run.ids_for(&key)
                    .into_iter()
                    .filter(|id| entry_holds(&key, *id, &self.revisions)),
            );
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Key runs and the entries in them (D-050-60).
    pub(crate) fn key_run_stats(&self) -> (usize, u64) {
        (
            self.key_runs.len(),
            self.key_runs.iter().map(|run| run.entries()).sum(),
        )
    }

    pub fn latest_meta(&self, id: NodeId) -> Option<&RevisionMeta> {
        self.revisions.get(&id)?.last()
    }

    /// Revisions of `id`, and those since its last tombstone.
    pub fn revision_counts(&self, id: NodeId) -> (u64, u64) {
        let Some(history) = self.revisions.get(&id) else {
            return (0, 0);
        };
        let since = history
            .iter()
            .rev()
            .take_while(|meta| !meta.tombstone)
            .count();
        (history.len() as u64, since as u64)
    }
}

/// What a shard indexes beyond its revision rows (D-050-56, D-050-57):
/// which tags get tag index rows, and which scopes get id sets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexFilters {
    pub tags: Select<TagId>,
    pub scopes: Select<SpaceId>,
}

impl IndexFilters {
    /// Index everything, as before declared indexes.
    pub fn all() -> Self {
        Self {
            tags: Select::All,
            scopes: Select::All,
        }
    }
}

/// What every shard of a database reads to build its maps: the filters, so
/// a plan change reaches all of them at once, and where the tag index and
/// scope sets spill to runs, if they do (D-050-60).
#[derive(Debug)]
pub struct ViewConfig {
    filters: ArcSwap<IndexFilters>,
    spill: Option<Arc<KeySpill>>,
}

impl ViewConfig {
    pub(crate) fn new(filters: IndexFilters, spill: Option<Arc<KeySpill>>) -> Self {
        Self {
            filters: ArcSwap::from_pointee(filters),
            spill,
        }
    }

    pub fn load(&self) -> arc_swap::Guard<Arc<IndexFilters>> {
        self.filters.load()
    }

    pub fn load_full(&self) -> Arc<IndexFilters> {
        self.filters.load_full()
    }

    pub fn store(&self, filters: Arc<IndexFilters>) {
        self.filters.store(filters);
    }

    pub(crate) fn spill(&self) -> Option<Arc<KeySpill>> {
        self.spill.clone()
    }
}

/// The config every shard of a database shares.
pub type ViewFilters = Arc<ViewConfig>;

/// Filters that index everything, all in memory.
pub fn all_filters() -> ViewFilters {
    Arc::new(ViewConfig::new(IndexFilters::all(), None))
}

pub struct ShardViewHandle {
    view: ArcSwap<ShardView>,
    filters: ViewFilters,
}

impl ShardViewHandle {
    pub fn new() -> Self {
        Self::with_filters(all_filters())
    }

    pub fn with_filters(filters: ViewFilters) -> Self {
        Self {
            view: ArcSwap::from_pointee(ShardView::empty()),
            filters,
        }
    }

    /// Rebuild the tag index and the scope sets under the current filters
    /// from the revision rows, which carry each revision's scope and tags,
    /// so no block is decoded. Run on the shard's own thread, like every
    /// other publish (D-050-56).
    pub fn reindex(&self) {
        let base = self.view.load_full();
        let prepared = PreparedIndex::build(&base, self.filters.load_full(), self.filters.spill());
        drop(self.install(prepared));
    }

    /// Publish maps built by [`PreparedIndex::build`] off the shard thread,
    /// first replaying every id written since their base view. Run on the
    /// shard's own thread. Does nothing if a full publish already adopted
    /// those filters (D-050-57). Returns the views it replaced, so the
    /// caller frees their maps off the shard thread.
    #[must_use]
    pub fn install(&self, prepared: PreparedIndex) -> Vec<Arc<ShardView>> {
        let cur = self.view.load_full();
        if *cur.filters == *prepared.maps.filter {
            return vec![prepared.base];
        }
        let PreparedIndex { base, mut maps } = prepared;
        let mut touched: Vec<NodeId> = cur.touched.iter().copied().collect();
        touched.sort_unstable();
        touched.dedup();
        for id in touched {
            if let Some(old) = base.revisions.get(&id).and_then(|history| history.last()) {
                unindex_latest(&mut maps, id, old);
            }
            if let Some(history) = cur.revisions.get(&id) {
                for meta in history.iter() {
                    maps.note_ever(meta.scope, id);
                }
                if let Some(latest) = history.last() {
                    index_latest(id, latest, &mut maps);
                }
            }
        }
        let next = ShardView {
            blocks: Arc::clone(&cur.blocks),
            segments: Arc::clone(&cur.segments),
            tail_ids: Arc::clone(&cur.tail_ids),
            frozen: cur.frozen,
            tags: Arc::new(maps.tags),
            filters: maps.filter,
            live_by_scope: Arc::new(maps.live_by_scope),
            ids_by_scope: Arc::new(maps.ids_by_scope),
            revisions: Arc::clone(&cur.revisions),
            touched: Arc::new(ImblVector::new()),
            key_runs: maps.runs,
            memory_entries: maps.entries,
        };
        let old = self.view.swap(Arc::new(next));
        vec![old, cur, base]
    }

    pub fn load(&self) -> Arc<ShardView> {
        self.view.load_full()
    }

    /// Replace blocks and derive every map from all claims. The tail
    /// becomes one segment (more past `MAX_SEGMENT_CLAIMS`). Open and
    /// compaction use this; each block is decoded once, in turn, and its
    /// claims are not kept.
    pub fn publish_full(&self, blocks: &[SealedBlock], tail: &[Claim]) {
        let segments = split_segment(tail);
        let mut metas: Vec<(NodeId, RevisionMeta)> = Vec::new();
        for block in blocks {
            let local = block.id().local;
            let decoded = block.decoded();
            metas.reserve(decoded.len());
            for claim in decoded.claims() {
                metas.push((claim.id(), RevisionMeta::from_claim(claim, local)));
            }
        }
        for claim in tail {
            metas.push((claim.id(), RevisionMeta::from_claim(claim, IN_TAIL)));
        }
        let filter = self.filters.load_full();
        let derived = derive_maps(metas, Arc::clone(&filter), self.filters.spill());
        let view = ShardView {
            blocks: Arc::from(blocks.to_vec()),
            tail_ids: segments
                .iter()
                .map(|segment| Arc::new(index_segment(segment)))
                .collect(),
            segments: Arc::from(segments),
            frozen: 0,
            tags: Arc::new(derived.tags),
            filters: filter,
            live_by_scope: Arc::new(derived.live_by_scope),
            ids_by_scope: Arc::new(derived.ids_by_scope),
            revisions: Arc::new(derived.revisions),
            touched: Arc::new(ImblVector::new()),
            key_runs: derived.runs,
            memory_entries: derived.entries,
        };
        self.view.store(Arc::new(view));
    }

    /// Keep the tail as it is now apart from later claims: a seal is about
    /// to write it to a block. Returns the view to seal.
    pub(crate) fn freeze_tail(&self) -> Arc<ShardView> {
        let mut next = (*self.view.load_full()).clone();
        next.frozen = next.segments.len();
        let next = Arc::new(next);
        self.view.store(Arc::clone(&next));
        next
    }

    /// The seal failed: the frozen claims are ordinary tail again. Returns
    /// them.
    pub(crate) fn thaw_tail(&self) -> Vec<Claim> {
        let mut next = (*self.view.load_full()).clone();
        let frozen = next.segments[..next.frozen]
            .iter()
            .flat_map(|segment| segment.iter().cloned())
            .collect();
        next.frozen = 0;
        self.view.store(Arc::new(next));
        frozen
    }

    /// The frozen tail became the newest of `blocks`. `revisions` are the
    /// rows of the frozen view, relocated to that block; `since` is what
    /// was published after the freeze. Every other map is unchanged, so the
    /// cost is `since`, not the block and not the shard. Returns the view it
    /// replaced, for the caller to free off the shard thread.
    #[must_use]
    pub(crate) fn publish_sealed(
        &self,
        blocks: &[SealedBlock],
        mut revisions: ImblMap<NodeId, RevisionList>,
        since: &[Claim],
    ) -> Arc<ShardView> {
        let prev = self.view.load_full();
        for claim in since {
            revisions
                .entry(claim.id())
                .or_default()
                .insert(RevisionMeta::from_claim(claim, IN_TAIL));
        }
        let mut next = (*prev).clone();
        next.blocks = Arc::from(blocks.to_vec());
        next.segments = Arc::from(&prev.segments[prev.frozen..]);
        next.tail_ids = Arc::from(&prev.tail_ids[prev.frozen..]);
        next.frozen = 0;
        next.revisions = Arc::new(revisions);
        self.view.store(Arc::new(next));
        prev
    }

    /// Publish one new tail segment. Blocks are shared.
    pub fn append_segment(&self, claims: Vec<Claim>) {
        if claims.is_empty() {
            return;
        }
        let prev = self.view.load_full();
        let mut segments = Vec::with_capacity(prev.segments.len() + 1);
        segments.extend(prev.segments.iter().cloned());
        let mut tail_ids = Vec::with_capacity(prev.tail_ids.len() + 1);
        tail_ids.extend(prev.tail_ids.iter().cloned());
        for segment in split_segment(&claims) {
            tail_ids.push(Arc::new(index_segment(&segment)));
            segments.push(segment);
        }
        // Log-structured: merge while the newest run is at least as large as
        // the one before it. Point lookup then probes O(log n) maps, not one
        // map per write group.
        while segments.len() >= prev.frozen + 2 {
            let last = segments.len() - 1;
            if segments[last].len() < segments[last - 1].len()
                || segments[last].len() + segments[last - 1].len() > MAX_SEGMENT_CLAIMS
            {
                break;
            }
            let right = segments.pop().expect("last segment");
            let left = segments.pop().expect("previous segment");
            tail_ids.pop();
            tail_ids.pop();
            let mut merged = Vec::with_capacity(left.len() + right.len());
            merged.extend(left.iter().cloned());
            merged.extend(right.iter().cloned());
            let merged: Arc<[Claim]> = Arc::from(merged);
            tail_ids.push(Arc::new(index_segment(&merged)));
            segments.push(merged);
        }
        let mut next = ShardView {
            blocks: Arc::clone(&prev.blocks),
            segments: Arc::from(segments),
            tail_ids: Arc::from(tail_ids),
            frozen: prev.frozen,
            tags: Arc::clone(&prev.tags),
            filters: Arc::clone(&prev.filters),
            live_by_scope: Arc::clone(&prev.live_by_scope),
            ids_by_scope: Arc::clone(&prev.ids_by_scope),
            revisions: Arc::clone(&prev.revisions),
            touched: Arc::clone(&prev.touched),
            key_runs: Arc::clone(&prev.key_runs),
            memory_entries: prev.memory_entries,
        };
        let filter = Arc::clone(&next.filters);
        if *filter != **self.filters.load() {
            // A reindex is on its way: note what it must catch up on.
            let mut touched = (*next.touched).clone();
            for claim in &claims {
                touched.push_back(claim.id());
            }
            next.touched = Arc::new(touched);
        }
        refresh_ids(&mut next, &claims, filter, self.filters.spill());
        self.view.store(Arc::new(next));
    }
}

/// The revision rows of `frozen` once its tail is the block `local`.
pub(crate) fn relocated(
    frozen: &ShardView,
    claims: &[Claim],
    local: u64,
) -> ImblMap<NodeId, RevisionList> {
    let mut revisions = (*frozen.revisions).clone();
    for claim in claims {
        let found = revisions
            .get_mut(&claim.id())
            .is_some_and(|history| history.relocate(claim.revision(), local));
        debug_assert!(found, "a sealed claim was in the tail's revisions");
    }
    revisions
}

impl Default for ShardViewHandle {
    fn default() -> Self {
        Self::new()
    }
}

/// The most claims one tail segment holds: its id map stores `u32`
/// offsets. A larger tail is split, and merging stops below this, so an
/// offset never saturates (audit L8). Small under `cfg(test)` so the split
/// paths run.
const MAX_SEGMENT_CLAIMS: usize = if cfg!(test) { 4096 } else { u32::MAX as usize };

fn split_segment(claims: &[Claim]) -> Vec<Arc<[Claim]>> {
    claims
        .chunks(MAX_SEGMENT_CLAIMS)
        .map(Arc::<[Claim]>::from)
        .collect()
}

fn index_segment(segment: &[Claim]) -> HashMap<NodeId, Vec<u32>> {
    let mut map: HashMap<NodeId, Vec<u32>> = HashMap::new();
    for (offset, claim) in segment.iter().enumerate() {
        let offset = u32::try_from(offset).expect("segments are split at MAX_SEGMENT_CLAIMS");
        map.entry(claim.id()).or_default().push(offset);
    }
    map
}

/// The block numbered `local`. Blocks are kept in id order (seal appends a
/// higher number, compaction replaces them all), so this is a binary
/// search, not a scan per lookup (M9). A miss falls back to a scan.
fn find_block(view: &ShardView, local: u64) -> Option<&SealedBlock> {
    match view
        .blocks
        .binary_search_by_key(&local, |block| block.id().local)
    {
        Ok(at) => view.blocks.get(at),
        Err(_) => view.blocks.iter().find(|block| block.id().local == local),
    }
}

fn tail_claims<'a>(
    view: &'a ShardView,
    id: NodeId,
) -> impl DoubleEndedIterator<Item = &'a Claim> + 'a {
    view.segments
        .iter()
        .zip(view.tail_ids.iter())
        .flat_map(move |(segment, ids)| {
            ids.get(&id)
                .into_iter()
                .flatten()
                .filter_map(move |offset| segment.get(*offset as usize))
        })
}

/// Every stored revision of `id`: the blocks its revision rows name, then
/// the tail. Each block is binary searched, not scanned.
pub fn claims_for(view: &ShardView, id: NodeId) -> Vec<Claim> {
    let mut out = Vec::new();
    if let Some(history) = view.revisions.get(&id) {
        let mut locals: Vec<u64> = history.iter().filter_map(RevisionMeta::sealed_in).collect();
        locals.sort_unstable();
        locals.dedup();
        for local in locals {
            if let Some(block) = find_block(view, local) {
                out.extend(block.of_id(id));
            }
        }
    }
    out.extend(tail_claims(view, id).cloned());
    out
}

/// One revision of `id`, without cloning the rest of its history.
pub fn claim_at(view: &ShardView, id: NodeId, revision: RevisionId) -> Option<Claim> {
    let meta = view.revisions.get(&id)?.find(revision)?;
    match meta.sealed_in() {
        Some(local) => find_block(view, local)?.find(id, revision),
        // Newest first: most reads of a hot id want its latest.
        None => tail_claims(view, id)
            .rev()
            .find(|claim| claim.revision() == revision)
            .cloned(),
    }
}

/// The latest revision of `id`, tombstone or not.
pub fn latest_claim(view: &ShardView, id: NodeId) -> Option<Claim> {
    let meta = view.latest_meta(id)?;
    claim_at(view, id, meta.revision)
}

/// The claims named by `keys`, decoding each page they touch once.
/// Results are in `keys` order; a key with no claim is skipped. Use this
/// for any read of many ids, so a scan over a small block cache decodes a
/// block once instead of once per id.
pub fn claims_at(view: &ShardView, keys: &[(NodeId, RevisionId)]) -> Vec<Claim> {
    let mut placed: Vec<(u64, usize)> = Vec::with_capacity(keys.len());
    let mut found: Vec<Option<Claim>> = vec![None; keys.len()];
    for (at, (id, revision)) in keys.iter().enumerate() {
        let Some(meta) = view.revisions.get(id).and_then(|h| h.find(*revision)) else {
            continue;
        };
        match meta.sealed_in() {
            Some(local) => placed.push((local, at)),
            None => {
                found[at] = tail_claims(view, *id)
                    .rev()
                    .find(|claim| claim.revision() == *revision)
                    .cloned();
            }
        }
    }
    placed.sort_unstable();
    for group in placed.chunk_by(|left, right| left.0 == right.0) {
        let Some(block) = find_block(view, group[0].0) else {
            continue;
        };
        let wanted: Vec<(usize, NodeId, RevisionId)> = group
            .iter()
            .map(|(_, at)| (*at, keys[*at].0, keys[*at].1))
            .collect();
        block.find_many(&wanted, &mut found);
    }
    found.into_iter().flatten().collect()
}

/// Latest revision of `id` admitted by `admits`.
pub fn latest_admitted_meta(
    view: &ShardView,
    id: NodeId,
    admits: impl Fn(SessionId, RevisionId) -> bool,
) -> Option<&RevisionMeta> {
    view.revisions
        .get(&id)?
        .iter()
        .rev()
        .find(|meta| admits(meta.session, meta.revision))
}

/// A shard's tag index and scope sets rebuilt under new filters from one
/// base view, off the shard thread (D-050-57). See [`ShardViewHandle::install`].
pub struct PreparedIndex {
    base: Arc<ShardView>,
    maps: DerivedMaps,
}

impl PreparedIndex {
    /// Build from `base`'s revision rows, which carry each revision's scope
    /// and tags, so no block is decoded.
    pub(crate) fn build(
        base: &Arc<ShardView>,
        filters: Arc<IndexFilters>,
        spill: Option<Arc<KeySpill>>,
    ) -> Self {
        let mut maps = DerivedMaps::new(filters, spill);
        for (id, history) in base.revisions.iter() {
            for meta in history.iter() {
                maps.note_ever(meta.scope, *id);
            }
            if let Some(latest) = history.last() {
                index_latest(*id, latest, &mut maps);
            }
            maybe_spill(&mut maps, &base.revisions);
        }
        Self {
            base: Arc::clone(base),
            maps,
        }
    }
}

struct DerivedMaps {
    /// Which tags and scopes get rows; read once per publish (D-050-56).
    filter: Arc<IndexFilters>,
    tags: ImblMap<TagIndexKey, IdSet>,
    live_by_scope: ImblMap<SpaceId, ImblSet<NodeId>>,
    ids_by_scope: ImblMap<SpaceId, ImblSet<NodeId>>,
    revisions: ImblMap<NodeId, RevisionList>,
    /// Entries already spilled, and where more go (D-050-60).
    runs: KeyRuns,
    entries: usize,
    spill: Option<Arc<KeySpill>>,
}

impl DerivedMaps {
    fn new(filter: Arc<IndexFilters>, spill: Option<Arc<KeySpill>>) -> Self {
        Self {
            filter,
            tags: ImblMap::new(),
            live_by_scope: ImblMap::new(),
            ids_by_scope: ImblMap::new(),
            revisions: ImblMap::new(),
            runs: KeyRuns::default(),
            entries: 0,
            spill,
        }
    }

    fn note_ever(&mut self, scope: SpaceId, id: NodeId) {
        if self.filter.scopes.contains(&scope) {
            self.ids_by_scope.entry(scope).or_default().insert(id);
            self.entries += 1;
        }
    }
}

/// Whether a run entry still holds for `id` as of `revisions`: a tag or
/// live entry needs the latest revision to match; an ever entry always does.
fn entry_holds(key: &EntryKey, id: NodeId, revisions: &ImblMap<NodeId, RevisionList>) -> bool {
    let latest = || revisions.get(&id).and_then(|history| history.last());
    match meaning(key) {
        KeyMeaning::Ever => true,
        KeyMeaning::Live(scope) => {
            latest().is_some_and(|meta| !meta.tombstone && meta.scope == scope)
        }
        KeyMeaning::Tag(scope, tag, value) => latest().is_some_and(|meta| {
            !meta.tombstone && meta.scope == scope && meta.tag_pairs().contains(&(tag, value))
        }),
    }
}

/// Once the maps pass the spill budget, write their entries to a sorted
/// run and empty them. `revisions` decides which old run entries a merge
/// may drop. A failed write keeps the entries in memory.
fn maybe_spill(maps: &mut DerivedMaps, revisions: &ImblMap<NodeId, RevisionList>) {
    let Some(spill) = maps.spill.clone() else {
        return;
    };
    if maps.entries < spill.entries {
        return;
    }
    let mut entries: Vec<(EntryKey, NodeId)> = Vec::with_capacity(maps.entries);
    for (key, ids) in maps.tags.iter() {
        let key = tag_key(key.scope, key.tag, key.value);
        entries.extend(ids.iter().map(|id| (key, *id)));
    }
    for (scope, ids) in maps.live_by_scope.iter() {
        let key = live_key(*scope);
        entries.extend(ids.iter().map(|id| (key, *id)));
    }
    for (scope, ids) in maps.ids_by_scope.iter() {
        let key = ever_key(*scope);
        entries.extend(ids.iter().map(|id| (key, *id)));
    }
    entries.sort_unstable();
    entries.dedup();
    let keep = |key: &EntryKey, id: NodeId| entry_holds(key, id, revisions);
    let written = KeyRun::write(&spill.spill, &entries)
        .and_then(|run| push_key_run(&spill.spill, &maps.runs, run, &keep));
    maps.entries = 0;
    if let Ok(runs) = written {
        maps.runs = runs;
        maps.tags = ImblMap::new();
        maps.live_by_scope = ImblMap::new();
        maps.ids_by_scope = ImblMap::new();
    }
}

fn derive_maps(
    mut metas: Vec<(NodeId, RevisionMeta)>,
    filter: Arc<IndexFilters>,
    spill: Option<Arc<KeySpill>>,
) -> DerivedMaps {
    metas.sort_by_key(|(id, meta)| (*id, meta.revision));
    let mut maps = DerivedMaps::new(filter, spill);
    let mut start = 0;
    while start < metas.len() {
        let id = metas[start].0;
        let end = start + metas[start..].partition_point(|(other, _)| *other == id);
        let history: Vec<RevisionMeta> = metas[start..end]
            .iter()
            .map(|(_, meta)| meta.clone())
            .collect();
        apply_meta(id, history, &mut maps);
        if maps.spill.is_some() {
            let revisions = maps.revisions.clone();
            maybe_spill(&mut maps, &revisions);
        }
        start = end;
    }
    maps
}

fn refresh_ids(
    next: &mut ShardView,
    added: &[Claim],
    filter: Arc<IndexFilters>,
    spill: Option<Arc<KeySpill>>,
) {
    // Group once: filtering `added` per id made a large intent O(k²) (M9).
    // A stable sort keeps each id's claims in intent order and costs one
    // pointer per claim; a map of per-id vecs cost an allocation per id.
    let mut sorted: Vec<&Claim> = added.iter().collect();
    sorted.sort_by_key(|claim| claim.id());
    let by_id = sorted
        .chunk_by(|left, right| left.id() == right.id())
        .map(|group| (group[0].id(), group));
    // Structural share: cloning an imbl map is O(1). Only touched ids change.
    let mut maps = DerivedMaps {
        filter,
        tags: (*next.tags).clone(),
        live_by_scope: (*next.live_by_scope).clone(),
        ids_by_scope: (*next.ids_by_scope).clone(),
        revisions: (*next.revisions).clone(),
        runs: Arc::clone(&next.key_runs),
        entries: next.memory_entries,
        spill,
    };
    for (id, claims) in by_id {
        let mut history = maps.revisions.get(&id).cloned().unwrap_or_default();
        if let Some(old) = history.last().cloned() {
            unindex_latest(&mut maps, id, &old);
        }
        for &claim in claims {
            history.insert(RevisionMeta::from_claim(claim, IN_TAIL));
            maps.note_ever(claim.scope(), id);
        }
        let latest = history.last().cloned();
        maps.revisions.insert(id, history);
        if let Some(latest) = latest {
            index_latest(id, &latest, &mut maps);
        }
    }
    if maps.spill.is_some() {
        let revisions = maps.revisions.clone();
        maybe_spill(&mut maps, &revisions);
    }
    next.tags = Arc::new(maps.tags);
    next.live_by_scope = Arc::new(maps.live_by_scope);
    next.ids_by_scope = Arc::new(maps.ids_by_scope);
    next.revisions = Arc::new(maps.revisions);
    next.key_runs = maps.runs;
    next.memory_entries = maps.entries;
}

/// Index one id's whole history, sorted by revision.
fn apply_meta(id: NodeId, history: Vec<RevisionMeta>, maps: &mut DerivedMaps) {
    for meta in &history {
        maps.note_ever(meta.scope, id);
    }
    let latest = history.last().cloned();
    maps.revisions
        .insert(id, history.into_iter().collect::<RevisionList>());
    if let Some(latest) = latest {
        index_latest(id, &latest, maps);
    }
}

fn index_latest(id: NodeId, meta: &RevisionMeta, maps: &mut DerivedMaps) {
    if meta.tombstone {
        return;
    }
    if maps.filter.scopes.contains(&meta.scope) {
        maps.live_by_scope.entry(meta.scope).or_default().insert(id);
        maps.entries += 1;
    }
    for (tag, value) in meta.tag_pairs() {
        if !maps.filter.tags.contains(tag) {
            continue;
        }
        maps.tags
            .entry(TagIndexKey {
                scope: meta.scope,
                tag: *tag,
                value: *value,
            })
            .or_default()
            .insert(id);
        maps.entries += 1;
    }
}

fn unindex_latest(maps: &mut DerivedMaps, id: NodeId, meta: &RevisionMeta) {
    if meta.tombstone {
        return;
    }
    for (tag, value) in meta.tag_pairs() {
        let key = TagIndexKey {
            scope: meta.scope,
            tag: *tag,
            value: *value,
        };
        if let Some(ids) = maps.tags.get_mut(&key) {
            ids.remove(&id);
            if ids.is_empty() {
                maps.tags.remove(&key);
            }
        }
    }
    if let Some(ids) = maps.live_by_scope.get_mut(&meta.scope) {
        ids.remove(&id);
        if ids.is_empty() {
            maps.live_by_scope.remove(&meta.scope);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{RevisionId, SpaceId};
    use crate::kind::Kind;
    use crate::live_tail::LiveTail;
    use crate::tags::{TagId, TagSet};

    fn claim(id: u128, seq: u64) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(seq),
            SpaceId(1),
            Kind::new("member"),
        )
    }

    #[test]
    fn a_tail_past_the_segment_limit_is_split_and_still_found() {
        let handle = ShardViewHandle::new();
        let tail: Vec<Claim> = (1..=5000).map(|n| claim(n, n as u64)).collect();
        handle.publish_full(&[], &tail);
        let more: Vec<Claim> = (5001..=9000).map(|n| claim(n, n as u64)).collect();
        handle.append_segment(more);
        for n in 9001..=9200 {
            handle.append_segment(vec![claim(n, n as u64)]);
        }
        let view = handle.load();
        assert!(
            view.segments
                .iter()
                .all(|segment| segment.len() <= MAX_SEGMENT_CLAIMS)
        );
        assert_eq!(view.segments.len(), view.tail_ids.len());
        for n in 1..=9200u128 {
            assert_eq!(claims_for(&view, NodeId::from_raw(n)).len(), 1, "id {n}");
        }
    }

    #[test]
    fn a_reader_keeps_the_view_it_loaded_across_a_seal() {
        let handle = ShardViewHandle::new();
        let mut tail = LiveTail::default();
        tail.push(claim(1, 1));
        handle.publish_full(&[], tail.claims());
        let held = handle.load();
        assert_eq!(held.len(), 1);
        let block = crate::block::SealedBlock::seal(0, 1, tail.take());
        handle.publish_full(std::slice::from_ref(&block), &[]);
        assert_eq!(held.len(), 1);
        assert_eq!(handle.load().blocks.len(), 1);
        assert_eq!(handle.load().tail_len(), 0);
    }

    #[test]
    fn claims_for_matches_a_full_scan_across_segments_and_a_seal() {
        let handle = ShardViewHandle::new();
        let mut all = Vec::new();
        for batch in 0..6u128 {
            let mut segment = Vec::new();
            for i in 0..15u128 {
                let item = claim((batch * 3 + i) % 11, (batch * 15 + i) as u64);
                segment.push(item.clone());
                all.push(item);
            }
            handle.append_segment(segment);
        }
        assert_scan(&handle.load(), &all);
        let block = crate::block::SealedBlock::seal(0, 1, all.clone());
        handle.publish_full(std::slice::from_ref(&block), &[]);
        handle.append_segment(vec![claim(3, 1_000), claim(3, 1_001)]);
        all.push(claim(3, 1_000));
        all.push(claim(3, 1_001));
        assert_scan(&handle.load(), &all);
    }

    #[test]
    fn tail_segments_stay_logarithmic() {
        let handle = ShardViewHandle::new();
        let mut all = Vec::new();
        for batch in 0..64u128 {
            let mut segment = Vec::new();
            for i in 0..32u128 {
                let item = claim(batch * 32 + i, (batch * 32 + i) as u64);
                segment.push(item.clone());
                all.push(item);
            }
            handle.append_segment(segment);
        }
        let view = handle.load();
        assert_eq!(view.tail_len(), all.len());
        let segments = view.segments.len();
        let bound = (usize::BITS - view.tail_len().leading_zeros()) as usize + 2;
        assert!(
            segments <= bound.max(2),
            "{segments} segments for {} claims",
            view.tail_len()
        );
        assert_scan(&view, &all);
    }

    #[test]
    fn scope_maps_follow_tombstone_move_and_tag_rewrite() {
        let handle = ShardViewHandle::new();
        let mut tags = TagSet::new();
        tags.insert(TagId(16), 9);
        handle.append_segment(vec![claim(1, 1).with_tags(tags)]);
        let view = handle.load();
        assert!(view.live_by_scope[&SpaceId(1)].contains(&NodeId::from_raw(1)));
        assert!(view.tags.contains_key(&TagIndexKey {
            scope: SpaceId(1),
            tag: TagId(16),
            value: 9,
        }));

        handle.append_segment(vec![
            Claim::new(
                NodeId::from_raw(1),
                RevisionId::legacy(2),
                SpaceId(2),
                Kind::new("member"),
            )
            .with_tags({
                let mut next = TagSet::new();
                next.insert(TagId(16), 8);
                next
            }),
        ]);
        let view = handle.load();
        assert!(
            view.live_by_scope
                .get(&SpaceId(1))
                .is_none_or(|ids| !ids.contains(&NodeId::from_raw(1)))
        );
        assert!(view.live_by_scope[&SpaceId(2)].contains(&NodeId::from_raw(1)));
        assert!(view.ids_by_scope[&SpaceId(1)].contains(&NodeId::from_raw(1)));
        assert!(view.tags.contains_key(&TagIndexKey {
            scope: SpaceId(2),
            tag: TagId(16),
            value: 8,
        }));
        assert!(!view.tags.contains_key(&TagIndexKey {
            scope: SpaceId(1),
            tag: TagId(16),
            value: 9,
        }));

        handle.append_segment(vec![
            Claim::new(
                NodeId::from_raw(1),
                RevisionId::legacy(3),
                SpaceId(2),
                Kind::new("member"),
            )
            .with_tombstone(true),
        ]);
        let view = handle.load();
        assert!(
            view.live_by_scope
                .get(&SpaceId(2))
                .is_none_or(|ids| !ids.contains(&NodeId::from_raw(1)))
        );
        assert_eq!(view.revisions[&NodeId::from_raw(1)].len(), 3);
        assert_eq!(
            claim_at(&view, NodeId::from_raw(1), RevisionId::legacy(2))
                .unwrap()
                .scope(),
            SpaceId(2)
        );
    }

    #[test]
    fn id_sets_move_between_shapes_and_keep_their_members() {
        let mut set = IdSet::default();
        let ids: Vec<NodeId> = (1..=20u128).rev().map(NodeId::from_raw).collect();
        for (n, id) in ids.iter().enumerate() {
            set.insert(*id);
            set.insert(*id);
            assert_eq!(set.len(), n + 1);
            match n + 1 {
                1 => assert!(matches!(set, IdSet::One(_))),
                2..=IdSet::FEW => assert!(matches!(set, IdSet::Few(_))),
                _ => assert!(matches!(set, IdSet::Many(_))),
            }
        }
        assert!(ids.iter().all(|id| set.contains(id)));
        for (n, id) in ids.iter().enumerate() {
            set.remove(id);
            assert!(!set.contains(id));
            assert_eq!(set.len(), ids.len() - n - 1);
        }
        assert!(matches!(set, IdSet::Empty));
    }

    #[test]
    fn a_seal_moves_revision_rows_to_the_block_and_matches_a_full_derive() {
        let handle = ShardViewHandle::new();
        let mut all = Vec::new();
        for n in 0..40u128 {
            let mut tags = TagSet::new();
            tags.insert(TagId(1), n as u64 % 3);
            let item = claim(n % 13, n as u64 + 1).with_tags(tags);
            handle.append_segment(vec![item.clone()]);
            all.push(item);
        }
        let block = crate::block::SealedBlock::seal(0, 9, all.clone());
        let frozen = handle.freeze_tail();
        // Commits go on while the block is written, on old ids and new.
        let since: Vec<Claim> = (0..9).map(|n| claim(n + 8, n as u64 + 100)).collect();
        for item in &since {
            handle.append_segment(vec![item.clone()]);
        }
        let rows = relocated(&frozen, block.decoded().claims(), 9);
        drop(handle.publish_sealed(std::slice::from_ref(&block), rows, &since));
        let sealed = handle.load();
        assert_eq!(sealed.tail_len(), since.len());
        let full = ShardViewHandle::new();
        full.publish_full(std::slice::from_ref(&block), &since);
        let full = full.load();
        for id in 0..17u128 {
            let id = NodeId::from_raw(id);
            let left: Vec<_> = sealed.revisions[&id].iter().cloned().collect();
            let right: Vec<_> = full.revisions[&id].iter().cloned().collect();
            assert_eq!(left, right);
            assert_eq!(claims_for(&sealed, id), claims_for(&full, id));
        }
        assert_eq!(sealed.tags.len(), full.tags.len());
        for (key, ids) in full.tags.iter() {
            let mut left: Vec<_> = sealed.tags[key].iter().copied().collect();
            let mut right: Vec<_> = ids.iter().copied().collect();
            left.sort();
            right.sort();
            assert_eq!(left, right);
        }
        assert_scan(&sealed, &all);
    }

    fn assert_scan(view: &ShardView, all: &[Claim]) {
        for id in 0..12u128 {
            let mut from_index = claims_for(view, NodeId::from_raw(id));
            let mut from_scan: Vec<_> = view
                .claims()
                .into_iter()
                .filter(|claim| claim.id() == NodeId::from_raw(id))
                .collect();
            from_index.sort_by_key(|claim| claim.revision());
            from_scan.sort_by_key(|claim| claim.revision());
            assert_eq!(from_index, from_scan, "id {id}");
            let _ = all;
        }
    }
}
