//! Trie of cells over vector keys.
//!
//! A full cell splits on one bit of one lane, into the keys that have a 0
//! there, a 1 there, and the keys too short to have it. The bit is the one
//! just past the prefix its keys share, on the lane that divides them best.
//! The cell remembers that bit and it alone decides where a later key goes,
//! so every key has one place, found in a step per level.
//!
//! A cell's cover is the longest common prefix of its whole subtree. A query
//! skips a cell only when the cover does not overlap it, which is safe
//! because the cover holds for every key below.
//!
//! Removing a cell's last item removes the cell: an emptied region keeps no
//! trace. That suits an index, which answers only what is here now. Storage
//! keeps a buried claim's history; ask it, not the trie, whether a key was
//! ever used (infinite-db D-050-37).

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, sync::Arc, vec, vec::Vec};

use crate::key::{Lane, VectorKey};
use crate::scalar::{BoxQuery, common_prefix, intersects_box, prefix_overlap};

/// `Clone` shares the node tree. A later insert or remove copies the path it
/// changes and leaves the previous tree in place.
#[derive(Clone, Debug)]
pub struct Trie {
    budget: usize,
    /// Fixed by the first insert. Every key in one trie has the same lane
    /// count; the split and cover code indexes lanes on that basis (M3).
    lanes: Option<usize>,
    root: Cell,
}

/// A key's lane count differs from the keys already in the trie.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneCountMismatch {
    pub expected: usize,
    pub found: usize,
}

impl core::fmt::Display for LaneCountMismatch {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "key has {} lanes but this trie holds {}-lane keys",
            self.found, self.expected
        )
    }
}

#[cfg(feature = "std")]
impl std::error::Error for LaneCountMismatch {}

#[derive(Clone, Debug)]
struct Cell {
    /// Longest common prefix of every key below, lanes open.
    key: VectorKey,
    /// The keys here. Empty once the cell has split.
    /// Each shared, so that changing a cell a clone still has copies a
    /// pointer per key.
    items: Arc<Vec<Arc<VectorKey>>>,
    split: Option<Arc<Split>>,
    /// Every key here has the same bits, so no split can part them.
    alike: bool,
}

#[derive(Clone, Debug)]
struct Split {
    lane: usize,
    bit: u16,
    /// Keys too short to have the bit, keys with a 0, keys with a 1.
    children: [Option<Cell>; 3],
}

impl Split {
    fn side(&self, key: &VectorKey) -> usize {
        side(&key.lanes[self.lane], self.bit)
    }
}

/// Which child of a split on `bit` a lane goes to.
fn side(lane: &Lane, bit: u16) -> usize {
    match (lane.len_bits > bit, lane.bit(bit)) {
        (false, _) => 0,
        (true, false) => 1,
        (true, true) => 2,
    }
}

impl Trie {
    pub fn new(budget: usize) -> Self {
        Self {
            budget: budget.max(1),
            lanes: None,
            root: Cell::of(Vec::new()),
        }
    }

    /// Insert `key`. The first key fixes the lane count; a key with another
    /// count is refused and the trie is unchanged.
    pub fn insert(&mut self, key: VectorKey) -> Result<(), LaneCountMismatch> {
        let found = key.lane_count();
        match self.lanes {
            Some(expected) if expected != found => {
                return Err(LaneCountMismatch { expected, found });
            }
            _ => self.lanes = Some(found),
        }
        insert_cell(&mut self.root, key, self.budget);
        Ok(())
    }

    /// The lane count every key in this trie has, once one is inserted.
    pub fn lane_count(&self) -> Option<usize> {
        self.lanes
    }

    pub fn leaves(&self) -> Vec<(VectorKey, Vec<VectorKey>)> {
        let mut out = Vec::new();
        walk(&self.root, &mut out);
        out
    }

    /// Keys whose cell overlaps `query` (either key is a prefix of the other).
    pub fn candidates(&self, query: &VectorKey) -> Vec<VectorKey> {
        let mut out = Vec::new();
        collect(&self.root, query, &mut out);
        out
    }

    /// Keys whose cell overlaps the box, or `None` when there are more than
    /// `limit`: a caller with a list of its own reads that faster than it
    /// looks up most of it key by key.
    pub fn candidates_in(&self, region: &BoxQuery, limit: usize) -> Option<Vec<VectorKey>> {
        let mut out = Vec::new();
        collect_box(&self.root, region, limit, &mut out).then_some(out)
    }

    /// Drop every copy of `key`. The cell covers are rebuilt so a removed key
    /// cannot keep pruning the keys that remain.
    pub fn remove(&mut self, key: &VectorKey) -> bool {
        if self.lanes.is_some_and(|lanes| lanes != key.lane_count()) {
            return false;
        }
        remove_cell(&mut self.root, key)
    }
}

impl Cell {
    fn of(items: Vec<Arc<VectorKey>>) -> Self {
        let mut cell = Self {
            key: VectorKey { lanes: Vec::new() },
            items: Arc::new(items),
            split: None,
            alike: false,
        };
        cover(&mut cell);
        cell
    }

    fn is_empty(&self) -> bool {
        self.items.is_empty() && self.split.is_none()
    }

    fn children(&self) -> impl Iterator<Item = &Cell> {
        self.split
            .iter()
            .flat_map(|split| split.children.iter().flatten())
    }
}

fn insert_cell(cell: &mut Cell, key: VectorKey, budget: usize) {
    // Another key with the same bits: the split that failed would again.
    cell.alike &= same_length(&cell.key, &key);
    note(cell, &key);
    cell.alike &= same_length(&cell.key, &key);
    if let Some(split) = &mut cell.split {
        let split = Arc::make_mut(split);
        match &mut split.children[side(&key.lanes[split.lane], split.bit)] {
            Some(child) => insert_cell(child, key, budget),
            empty => *empty = Some(Cell::of(vec![Arc::new(key)])),
        }
        return;
    }
    Arc::make_mut(&mut cell.items).push(Arc::new(key));
    if cell.items.len() > budget && !cell.alike {
        split_cell(cell, budget);
    }
}

fn same_length(cover: &VectorKey, key: &VectorKey) -> bool {
    let mut lanes = cover.lanes.iter().zip(&key.lanes);
    lanes.all(|(cover, lane)| cover.len_bits == lane.len_bits)
}

fn remove_cell(cell: &mut Cell, key: &VectorKey) -> bool {
    let Some(split) = &mut cell.split else {
        if !cell.items.iter().any(|item| **item == *key) {
            return false;
        }
        Arc::make_mut(&mut cell.items).retain(|item| **item != *key);
        cover(cell);
        return true;
    };
    let side = split.side(key);
    let Some(child) = &split.children[side] else {
        return false;
    };
    // Looked for first, so that a miss copies nothing a clone shares.
    if !holds(child, key) {
        return false;
    }
    let children = &mut Arc::make_mut(split).children;
    let child = children[side].as_mut().expect("looked at above");
    remove_cell(child, key);
    if child.is_empty() {
        children[side] = None;
        // A split with one side left is a level for nothing.
        if children.iter().flatten().count() == 1 {
            let last = children.iter_mut().find_map(Option::take);
            *cell = last.expect("counted above");
            return true;
        }
    }
    cover(cell);
    true
}

fn holds(cell: &Cell, key: &VectorKey) -> bool {
    match &cell.split {
        None => cell.items.iter().any(|item| **item == *key),
        Some(split) => split.children[split.side(key)]
            .as_ref()
            .is_some_and(|child| holds(child, key)),
    }
}

/// Intersect `key` into the cell cover. The result is a prefix of the
/// previous cover, and of the key just noted.
fn note(cell: &mut Cell, key: &VectorKey) {
    if key.lanes.is_empty() {
        return;
    }
    if cell.key.lanes.is_empty() {
        cell.key = opened(key);
        return;
    }
    if let Some(prefix) = common_prefix(&cell.key, key) {
        cell.key = VectorKey {
            lanes: prefix.lanes,
        };
    }
}

fn opened(key: &VectorKey) -> VectorKey {
    let mut acc = key.clone();
    acc.lanes.iter_mut().for_each(|lane| lane.closed = false);
    acc
}

/// Rebuild the cover from the items or the children's covers. Used after a
/// split or a removal, where the cover may need to grow.
fn cover(cell: &mut Cell) {
    cell.key = VectorKey { lanes: Vec::new() };
    let items = Arc::clone(&cell.items);
    for item in items.iter() {
        note(cell, item);
    }
    if let Some(split) = cell.split.clone() {
        for child in split.children.iter().flatten() {
            note(cell, &child.key);
        }
    }
}

fn split_cell(cell: &mut Cell, budget: usize) {
    let Some((lane, bit)) = best_split(cell) else {
        cell.alike = true;
        return;
    };
    let mut groups = [Vec::new(), Vec::new(), Vec::new()];
    for item in Arc::unwrap_or_clone(core::mem::take(&mut cell.items)) {
        groups[side(&item.lanes[lane], bit)].push(item);
    }
    let children = groups.map(|group| {
        if group.is_empty() {
            return None;
        }
        let mut child = Cell::of(group);
        if child.items.len() > budget {
            split_cell(&mut child, budget);
        }
        Some(child)
    });
    cell.split = Some(Arc::new(Split {
        lane,
        bit,
        children,
    }));
}

/// The lane, and its first bit the keys do not share, that leaves the
/// fewest keys together. `None` when every key has the same bits.
fn best_split(cell: &Cell) -> Option<(usize, u16)> {
    let mut best: Option<(usize, u16, usize)> = None;
    for (lane, shared) in cell.key.lanes.iter().enumerate() {
        let bit = shared.len_bits;
        let mut counts = [0usize; 3];
        for item in cell.items.iter() {
            counts[side(&item.lanes[lane], bit)] += 1;
        }
        let most = counts.into_iter().max().unwrap_or(0);
        if most < cell.items.len() && best.is_none_or(|(_, _, least)| most < least) {
            best = Some((lane, bit, most));
        }
    }
    best.map(|(lane, bit, _)| (lane, bit))
}

fn walk(cell: &Cell, out: &mut Vec<(VectorKey, Vec<VectorKey>)>) {
    if !cell.items.is_empty() {
        let items = cell.items.iter().map(|item| VectorKey::clone(item));
        out.push((cell.key.clone(), items.collect()));
    }
    for child in cell.children() {
        walk(child, out);
    }
}

fn matching_items(items: &[Arc<VectorKey>], query: &VectorKey) -> Vec<VectorKey> {
    #[cfg(feature = "std")]
    {
        let lanes_fit = !items.is_empty()
            && query.lane_count() > 0
            && items
                .iter()
                .all(|item| item.lane_count() == query.lane_count())
            && query.lanes.iter().all(|lane| lane.len_bits <= 64);
        if lanes_fit {
            let mut mask = alloc::vec![true; items.len()];
            for lane in 0..query.lane_count() {
                let owned: alloc::vec::Vec<_> =
                    items.iter().map(|item| item.lanes[lane].clone()).collect();
                let batch = crate::soa::LaneBatch::from_lanes(&owned);
                let hit = crate::dispatch::batch_contains(&query.lanes[lane], &batch);
                for (index, bit) in hit.into_iter().enumerate() {
                    mask[index] &= bit;
                }
            }
            let mut out = Vec::new();
            for (index, item) in items.iter().enumerate() {
                if mask[index] || crate::scalar::contains(item, query) {
                    out.push(VectorKey::clone(item));
                }
            }
            return out;
        }
    }
    items
        .iter()
        .filter(|item| prefix_overlap(item, query))
        .map(|item| VectorKey::clone(item))
        .collect()
}

fn collect(cell: &Cell, query: &VectorKey, out: &mut Vec<VectorKey>) {
    // The key covers the subtree, so a miss here misses every child too.
    if !cell.key.lanes.is_empty() && !prefix_overlap(&cell.key, query) {
        return;
    }
    out.extend(matching_items(&cell.items[..], query));
    for child in cell.children() {
        collect(child, query, out);
    }
}

/// `false` once `out` passes `limit`.
fn collect_box(cell: &Cell, region: &BoxQuery, limit: usize, out: &mut Vec<VectorKey>) -> bool {
    if !intersects_box(&cell.key, region) {
        return true;
    }
    let inside = cell.items.iter().filter(|key| intersects_box(key, region));
    out.extend(inside.map(|key| VectorKey::clone(key)));
    let mut children = cell.children();
    out.len() <= limit && children.all(|child| collect_box(child, region, limit, out))
}
