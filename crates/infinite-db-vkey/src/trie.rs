//! Trie of cells over vector keys.
//!
//! A full cell splits by extending one lane one bit. The lane is the one with
//! the widest occupied spread (both next-bits present, and the larger minority).
//! A cell's key is the longest common prefix of its whole subtree: its own
//! records and every child's key. A query prunes a cell only when that key
//! does not overlap, which is safe because the key covers the children.
//!
//! Removing a cell's last item removes the cell: an emptied region keeps no
//! trace. That suits an index, which answers only what is here now. Storage
//! keeps a buried claim's history; ask it, not the trie, whether a key was
//! ever used (infinite-db D-050-37).

#[allow(unused_imports)]
use alloc::{boxed::Box, string::String, sync::Arc, vec, vec::Vec};

use crate::key::{Lane, VectorKey};
use crate::scalar::{common_prefix, prefix_overlap};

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
    key: VectorKey,
    items: Arc<Vec<VectorKey>>,
    children: Arc<Vec<Cell>>,
    /// The last split could not separate these items. Identical keys must not
    /// retry that split on every insert.
    split_failed: bool,
}

fn items_mut(cell: &mut Cell) -> &mut Vec<VectorKey> {
    Arc::make_mut(&mut cell.items)
}

fn children_mut(cell: &mut Cell) -> &mut Vec<Cell> {
    Arc::make_mut(&mut cell.children)
}

impl Trie {
    pub fn new(budget: usize) -> Self {
        Self {
            budget: budget.max(1),
            lanes: None,
            root: Cell {
                key: VectorKey { lanes: Vec::new() },
                items: Arc::new(Vec::new()),
                children: Arc::new(Vec::new()),
                split_failed: false,
            },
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

    /// Drop every copy of `key`. The cell covers are rebuilt so a removed key
    /// cannot keep pruning the keys that remain.
    pub fn remove(&mut self, key: &VectorKey) -> bool {
        if self.lanes.is_some_and(|lanes| lanes != key.lane_count()) {
            return false;
        }
        remove_cell(&mut self.root, key)
    }
}

fn empty_like(key: &VectorKey) -> VectorKey {
    VectorKey {
        lanes: key.lanes.iter().map(|_| Lane::empty(false)).collect(),
    }
}

fn insert_cell(cell: &mut Cell, key: VectorKey, budget: usize) {
    if cell.children.is_empty() {
        let duplicate = cell.split_failed && cell.items.first().is_some_and(|item| item == &key);
        let noted = key.clone();
        items_mut(cell).push(key);
        note(cell, &noted);
        if cell.items.len() > budget && !duplicate {
            cell.split_failed = !split(cell, budget);
        }
        return;
    }
    if let Some(index) = cell
        .children
        .iter()
        .position(|child| child_covers(child, &key))
    {
        insert_cell(&mut children_mut(cell)[index], key, budget);
        // A child's cover can shrink. Intersect it back into the parent so
        // the parent key still covers that child.
        let child_key = cell.children[index].key.clone();
        note(cell, &child_key);
    } else {
        let noted = key.clone();
        items_mut(cell).push(key);
        note(cell, &noted);
    }
}

fn remove_cell(cell: &mut Cell, key: &VectorKey) -> bool {
    let items = items_mut(cell);
    let before = items.len();
    items.retain(|item| item != key);
    let mut removed = items.len() != before;
    // A cover widens as keys arrive, so a sibling that does not hold `key`
    // can be the first child whose cover matches. Visit every match.
    let mut index = 0;
    while index < cell.children.len() {
        if !child_covers(&cell.children[index], key) {
            index += 1;
            continue;
        }
        if remove_cell(&mut children_mut(cell)[index], key) {
            removed = true;
        }
        let empty =
            cell.children[index].items.is_empty() && cell.children[index].children.is_empty();
        if empty {
            children_mut(cell).remove(index);
        } else {
            index += 1;
        }
    }
    if removed {
        cell.split_failed = false;
        cover(cell);
    }
    removed
}

fn child_covers(child: &Cell, key: &VectorKey) -> bool {
    child
        .key
        .lanes
        .iter()
        .zip(key.lanes.iter())
        .all(|(cell_lane, key_lane)| {
            cell_lane.len_bits <= key_lane.len_bits
                && (0..cell_lane.len_bits).all(|i| cell_lane.bit(i) == key_lane.bit(i))
        })
}

/// Intersect `key` into the cell cover. A cell that already covers its
/// children stays a cover: the result is a prefix of the previous key, and
/// of the key just noted.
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

/// Rebuild the cover from direct items and child covers. Used after a split
/// or a removal, where the cover may need to grow.
fn cover(cell: &mut Cell) {
    cell.key = VectorKey { lanes: Vec::new() };
    let items = Arc::clone(&cell.items);
    let child_keys: Vec<VectorKey> = cell
        .children
        .iter()
        .map(|child| child.key.clone())
        .collect();
    for item in items.iter() {
        note(cell, item);
    }
    for key in &child_keys {
        note(cell, key);
    }
}

fn split(cell: &mut Cell, budget: usize) -> bool {
    let Some(lane) = widest_lane(cell) else {
        return false;
    };
    let len = cell.key.lanes[lane].len_bits;
    let mut zeros = Vec::new();
    let mut ones = Vec::new();
    let mut rest = Vec::new();
    for item in items_mut(cell).drain(..) {
        if item.lanes[lane].len_bits <= len {
            rest.push(item);
            continue;
        }
        if item.lanes[lane].bit(len) {
            ones.push(item);
        } else {
            zeros.push(item);
        }
    }
    if zeros.is_empty() || ones.is_empty() {
        let items = items_mut(cell);
        *items = rest;
        items.extend(zeros);
        items.extend(ones);
        cover(cell);
        return false;
    }
    cell.items = Arc::new(rest);
    cell.split_failed = false;
    for group in [zeros, ones] {
        let mut child = Cell {
            key: empty_like(&group[0]),
            items: Arc::new(group),
            children: Arc::new(Vec::new()),
            split_failed: false,
        };
        cover(&mut child);
        if child.items.len() > budget && !split(&mut child, budget) {
            child.split_failed = true;
        }
        children_mut(cell).push(child);
    }
    cover(cell);
    true
}

fn widest_lane(cell: &Cell) -> Option<usize> {
    let lanes = cell.key.lane_count();
    if lanes == 0 {
        return None;
    }
    let mut best: Option<(usize, usize)> = None;
    for lane in 0..lanes {
        let len = cell.key.lanes[lane].len_bits;
        let mut zeros = 0;
        let mut ones = 0;
        for item in cell.items.iter() {
            if item.lanes[lane].len_bits <= len {
                continue;
            }
            if item.lanes[lane].bit(len) {
                ones += 1;
            } else {
                zeros += 1;
            }
        }
        let spread = zeros.min(ones);
        if spread > 0 && best.map(|(_, s)| spread > s).unwrap_or(true) {
            best = Some((lane, spread));
        }
    }
    best.map(|(lane, _)| lane)
}

fn walk(cell: &Cell, out: &mut Vec<(VectorKey, Vec<VectorKey>)>) {
    if !cell.items.is_empty() {
        out.push((cell.key.clone(), cell.items.as_ref().clone()));
    }
    for child in cell.children.iter() {
        walk(child, out);
    }
}

fn matching_items(items: &[VectorKey], query: &VectorKey) -> Vec<VectorKey> {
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
                    out.push(item.clone());
                }
            }
            return out;
        }
    }
    items
        .iter()
        .filter(|item| prefix_overlap(item, query))
        .cloned()
        .collect()
}

fn collect(cell: &Cell, query: &VectorKey, out: &mut Vec<VectorKey>) {
    // The key covers the subtree, so a miss here misses every child too.
    if !cell.key.lanes.is_empty() && !prefix_overlap(&cell.key, query) {
        return;
    }
    out.extend(matching_items(&cell.items[..], query));
    for child in cell.children.iter() {
        collect(child, query, out);
    }
}
