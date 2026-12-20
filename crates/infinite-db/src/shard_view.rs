//! One shard's sealed blocks and live tail, published together.
//!
//! Readers load an `Arc`. New tail claims are appended as their own segment,
//! sharing the previous block list and the sealed id index. The id index is
//! rebuilt only when blocks change (open, seal, compact).

use std::collections::HashMap;
use std::sync::Arc;

use imbl::{HashMap as ImblMap, HashSet as ImblSet, Vector as ImblVector};

use arc_swap::ArcSwap;

use crate::block::SealedBlock;
use crate::claim::Claim;
use crate::hlc::SessionId;
use crate::id_index::IdIndex;
use crate::ids::{NodeId, RevisionId, SpaceId};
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

/// One stored revision without its payload. Sealed latest reads walk this list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevisionMeta {
    pub revision: RevisionId,
    pub session: SessionId,
    pub tombstone: bool,
    pub scope: SpaceId,
    pub kind: Kind,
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

    /// Appends a row. A short list shared with a published view is copied
    /// (it is short); a long one clones in O(1) and shares its chunks.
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
    fn from_claim(claim: &Claim) -> Self {
        Self {
            revision: claim.revision(),
            session: claim.session(),
            tombstone: claim.tombstone(),
            scope: claim.scope(),
            kind: claim.kind().clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ShardView {
    pub blocks: Arc<[SealedBlock]>,
    pub index: Arc<IdIndex>,
    /// Append-only unsealed segments. A publish of new claims pushes one.
    pub segments: Arc<[Arc<[Claim]>]>,
    /// Per-segment `NodeId → offsets`. Point fetch does not scan the tail.
    /// Each map is shared so a publish does not clone the whole tail index.
    tail_ids: Arc<[TailIdMap]>,
    /// Highest revision of each id. Rebuilt on open, seal, and compact.
    pub latest: Arc<ImblMap<NodeId, Claim>>,
    /// Non-tombstone revisions after the last tombstone.
    pub since_tombstone: Arc<ImblMap<NodeId, u64>>,
    /// Every stored revision of each id, including tombstones.
    pub revision_total: Arc<ImblMap<NodeId, u64>>,
    /// Latest-live `(scope, TagId, value) → ids`.
    pub tags: Arc<ImblMap<TagIndexKey, ImblSet<NodeId>>>,
    /// Live ids whose latest revision is in that scope.
    pub live_by_scope: Arc<ImblMap<SpaceId, ImblSet<NodeId>>>,
    /// Every id that has ever been written in that scope.
    pub ids_by_scope: Arc<ImblMap<SpaceId, ImblSet<NodeId>>>,
    /// Sorted revision metadata for each id. The inner vec is shared so a
    /// publish clones one id's history, not every id's.
    /// A short history is a shared `Vec`; a long one is a persistent
    /// vector, so a write to a hot id appends in O(log n) (M9).
    pub revisions: Arc<ImblMap<NodeId, RevisionList>>,
}

impl ShardView {
    pub fn empty() -> Self {
        Self {
            blocks: Arc::from([]),
            index: Arc::new(IdIndex::default()),
            segments: Arc::from([]),
            tail_ids: Arc::from([]),
            latest: Arc::new(ImblMap::new()),
            since_tombstone: Arc::new(ImblMap::new()),
            revision_total: Arc::new(ImblMap::new()),
            tags: Arc::new(ImblMap::new()),
            live_by_scope: Arc::new(ImblMap::new()),
            ids_by_scope: Arc::new(ImblMap::new()),
            revisions: Arc::new(ImblMap::new()),
        }
    }

    pub fn claims(&self) -> Vec<Claim> {
        let mut out = Vec::new();
        for block in self.blocks.iter() {
            out.extend(block.claims.iter().cloned());
        }
        for segment in self.segments.iter() {
            out.extend(segment.iter().cloned());
        }
        out
    }

    pub fn len(&self) -> usize {
        self.blocks
            .iter()
            .map(|block| block.claims.len())
            .sum::<usize>()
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
}

pub struct ShardViewHandle {
    view: ArcSwap<ShardView>,
}

impl ShardViewHandle {
    pub fn new() -> Self {
        Self {
            view: ArcSwap::from_pointee(ShardView::empty()),
        }
    }

    pub fn load(&self) -> Arc<ShardView> {
        self.view.load_full()
    }

    /// Replace blocks and the sealed id index. The tail becomes one segment
    /// (more past [`MAX_SEGMENT_CLAIMS`]).
    pub fn publish_full(&self, blocks: &[SealedBlock], tail: &[Claim]) {
        let segments = split_segment(tail);
        let mut all = Vec::new();
        for block in blocks {
            all.extend(block.claims.iter().cloned());
        }
        all.extend(tail.iter().cloned());
        let derived = derive_maps(&all);
        let view = ShardView {
            index: Arc::new(IdIndex::from_blocks(blocks)),
            blocks: Arc::from(blocks.to_vec()),
            tail_ids: segments
                .iter()
                .map(|segment| Arc::new(index_segment(segment)))
                .collect(),
            segments: Arc::from(segments),
            latest: Arc::new(derived.latest),
            since_tombstone: Arc::new(derived.since_tombstone),
            revision_total: Arc::new(derived.revision_total),
            tags: Arc::new(derived.tags),
            live_by_scope: Arc::new(derived.live_by_scope),
            ids_by_scope: Arc::new(derived.ids_by_scope),
            revisions: Arc::new(derived.revisions),
        };
        self.view.store(Arc::new(view));
    }

    /// Publish one new tail segment. Blocks and the sealed id index are shared.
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
        while segments.len() >= 2 {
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
            index: Arc::clone(&prev.index),
            segments: Arc::from(segments),
            tail_ids: Arc::from(tail_ids),
            latest: Arc::clone(&prev.latest),
            since_tombstone: Arc::clone(&prev.since_tombstone),
            revision_total: Arc::clone(&prev.revision_total),
            tags: Arc::clone(&prev.tags),
            live_by_scope: Arc::clone(&prev.live_by_scope),
            ids_by_scope: Arc::clone(&prev.ids_by_scope),
            revisions: Arc::clone(&prev.revisions),
        };
        refresh_ids(&mut next, &claims);
        self.view.store(Arc::new(next));
    }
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

/// The block with `id`. Blocks are kept in id order (seal appends a higher
/// number, compaction replaces them all), so this is a binary search, not a
/// scan per lookup (M9). A miss falls back to a scan.
fn find_block(view: &ShardView, id: crate::block::BlockId) -> Option<&SealedBlock> {
    match view.blocks.binary_search_by_key(&id, |block| block.id) {
        Ok(at) => view.blocks.get(at),
        Err(_) => view.blocks.iter().find(|block| block.id == id),
    }
}

/// Claims for `id` from the sealed id index plus each tail segment's id map.
pub fn claims_for(view: &ShardView, id: NodeId) -> Vec<Claim> {
    let mut out = Vec::new();
    for block_id in view.index.blocks_for(id) {
        if let Some(block) = find_block(view, *block_id) {
            out.extend(
                block
                    .claims
                    .iter()
                    .filter(|claim| claim.id() == id)
                    .cloned(),
            );
        }
    }
    for (segment, ids) in view.segments.iter().zip(view.tail_ids.iter()) {
        if let Some(offsets) = ids.get(&id) {
            for offset in offsets {
                if let Some(claim) = segment.get(*offset as usize) {
                    out.push(claim.clone());
                }
            }
        }
    }
    out
}

/// One revision of `id`, without cloning the rest of its history.
pub fn claim_at(view: &ShardView, id: NodeId, revision: RevisionId) -> Option<Claim> {
    for block_id in view.index.blocks_for(id) {
        if let Some(block) = find_block(view, *block_id) {
            if let Some(claim) = block
                .claims
                .iter()
                .find(|claim| claim.id() == id && claim.revision() == revision)
            {
                return Some(claim.clone());
            }
        }
    }
    for (segment, ids) in view.segments.iter().zip(view.tail_ids.iter()) {
        if let Some(offsets) = ids.get(&id) {
            for offset in offsets {
                if let Some(claim) = segment.get(*offset as usize) {
                    if claim.revision() == revision {
                        return Some(claim.clone());
                    }
                }
            }
        }
    }
    None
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

struct DerivedMaps {
    latest: ImblMap<NodeId, Claim>,
    since_tombstone: ImblMap<NodeId, u64>,
    revision_total: ImblMap<NodeId, u64>,
    tags: ImblMap<TagIndexKey, ImblSet<NodeId>>,
    live_by_scope: ImblMap<SpaceId, ImblSet<NodeId>>,
    ids_by_scope: ImblMap<SpaceId, ImblSet<NodeId>>,
    revisions: ImblMap<NodeId, RevisionList>,
}

fn derive_maps(claims: &[Claim]) -> DerivedMaps {
    let mut by_id: HashMap<NodeId, Vec<Claim>> = HashMap::new();
    for claim in claims {
        by_id.entry(claim.id()).or_default().push(claim.clone());
    }
    let mut maps = DerivedMaps {
        latest: ImblMap::new(),
        since_tombstone: ImblMap::new(),
        revision_total: ImblMap::new(),
        tags: ImblMap::new(),
        live_by_scope: ImblMap::new(),
        ids_by_scope: ImblMap::new(),
        revisions: ImblMap::new(),
    };
    for (id, mut history) in by_id {
        history.sort_by_key(Claim::revision);
        apply_history(id, &history, &mut maps);
    }
    maps
}

fn refresh_ids(next: &mut ShardView, added: &[Claim]) {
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
        latest: (*next.latest).clone(),
        since_tombstone: (*next.since_tombstone).clone(),
        revision_total: (*next.revision_total).clone(),
        tags: (*next.tags).clone(),
        live_by_scope: (*next.live_by_scope).clone(),
        ids_by_scope: (*next.ids_by_scope).clone(),
        revisions: (*next.revisions).clone(),
    };
    for (id, claims) in by_id {
        if let Some(old) = maps.latest.get(&id).cloned() {
            unindex_latest(&mut maps, &old);
        }
        let mut history = maps.revisions.get(&id).cloned().unwrap_or_default();
        let mut latest_claim = maps.latest.get(&id).cloned();
        let mut in_order = true;
        let mut since = maps.since_tombstone.get(&id).copied().unwrap_or(0);
        for &claim in claims {
            if history
                .last()
                .is_some_and(|last| claim.revision() < last.revision)
            {
                in_order = false;
            }
            history.push_back(RevisionMeta::from_claim(claim));
            since = if claim.tombstone() {
                0
            } else {
                since.saturating_add(1)
            };
            maps.ids_by_scope
                .entry(claim.scope())
                .or_default()
                .insert(id);
            if latest_claim
                .as_ref()
                .is_none_or(|current| claim.revision() >= current.revision())
            {
                latest_claim = Some(claim.clone());
            }
        }
        if in_order {
            // The common case: each new revision is the newest. Append and
            // carry the counts forward without walking the history.
            maps.revision_total.insert(id, history.len() as u64);
            maps.since_tombstone.insert(id, since);
            maps.revisions.insert(id, history);
            index_latest(id, latest_claim, &mut maps);
        } else {
            let mut sorted: Vec<RevisionMeta> = history.into_iter().collect();
            sorted.sort_by_key(|meta| meta.revision);
            apply_meta(id, &sorted, latest_claim, &mut maps);
        }
    }
    next.latest = Arc::new(maps.latest);
    next.since_tombstone = Arc::new(maps.since_tombstone);
    next.revision_total = Arc::new(maps.revision_total);
    next.tags = Arc::new(maps.tags);
    next.live_by_scope = Arc::new(maps.live_by_scope);
    next.ids_by_scope = Arc::new(maps.ids_by_scope);
    next.revisions = Arc::new(maps.revisions);
}

fn apply_history(id: NodeId, history: &[Claim], maps: &mut DerivedMaps) {
    for claim in history {
        maps.ids_by_scope
            .entry(claim.scope())
            .or_default()
            .insert(id);
    }
    let metas: Vec<RevisionMeta> = history.iter().map(RevisionMeta::from_claim).collect();
    apply_meta(id, &metas, history.last().cloned(), maps);
}

fn apply_meta(
    id: NodeId,
    history: &[RevisionMeta],
    latest_claim: Option<Claim>,
    maps: &mut DerivedMaps,
) {
    maps.revision_total.insert(id, history.len() as u64);
    let mut count = 0u64;
    for meta in history {
        if meta.tombstone {
            count = 0;
        } else {
            count = count.saturating_add(1);
        }
    }
    maps.since_tombstone.insert(id, count);
    maps.revisions
        .insert(id, history.iter().cloned().collect::<RevisionList>());
    index_latest(id, latest_claim, maps);
}

fn index_latest(id: NodeId, latest_claim: Option<Claim>, maps: &mut DerivedMaps) {
    if let Some(claim) = latest_claim {
        if !claim.tombstone() {
            maps.live_by_scope
                .entry(claim.scope())
                .or_default()
                .insert(id);
            index_tags(&mut maps.tags, &claim);
        }
        maps.latest.insert(id, claim);
    }
}

fn unindex_latest(maps: &mut DerivedMaps, claim: &Claim) {
    if claim.tombstone() {
        return;
    }
    unindex_tags(&mut maps.tags, claim);
    if let Some(ids) = maps.live_by_scope.get_mut(&claim.scope()) {
        ids.remove(&claim.id());
        if ids.is_empty() {
            maps.live_by_scope.remove(&claim.scope());
        }
    }
}

fn index_tags(tags: &mut ImblMap<TagIndexKey, ImblSet<NodeId>>, claim: &Claim) {
    if claim.tombstone() {
        return;
    }
    for (tag, value) in claim.tags().iter() {
        tags.entry(TagIndexKey {
            scope: claim.scope(),
            tag,
            value,
        })
        .or_default()
        .insert(claim.id());
    }
}

fn unindex_tags(tags: &mut ImblMap<TagIndexKey, ImblSet<NodeId>>, claim: &Claim) {
    if claim.tombstone() {
        return;
    }
    for (tag, value) in claim.tags().iter() {
        let key = TagIndexKey {
            scope: claim.scope(),
            tag,
            value,
        };
        if let Some(ids) = tags.get_mut(&key) {
            ids.remove(&claim.id());
            if ids.is_empty() {
                tags.remove(&key);
            }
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
