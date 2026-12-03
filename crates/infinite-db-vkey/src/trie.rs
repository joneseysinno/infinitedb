//! Trie of cells over vector keys.
//!
//! A full cell splits by extending one lane one bit. The lane is the one with
//! the widest occupied spread (both next-bits present, and the larger minority).
//! A leaf's cell key is the longest common prefix of its records, so the cell
//! is the tightest cell that contains them.

use crate::key::{Lane, VectorKey};
use crate::scalar::{common_prefix, prefix_overlap};

#[derive(Clone, Debug)]
pub struct Trie {
    budget: usize,
    root: Cell,
}

#[derive(Clone, Debug)]
struct Cell {
    key: VectorKey,
    items: Vec<VectorKey>,
    children: Vec<Cell>,
    /// The last split could not separate these items. Identical keys must not
    /// retry that split on every insert.
    split_failed: bool,
}

impl Trie {
    pub fn new(budget: usize) -> Self {
        Self {
            budget: budget.max(1),
            root: Cell {
                key: VectorKey { lanes: Vec::new() },
                items: Vec::new(),
                children: Vec::new(),
                split_failed: false,
            },
        }
    }

    pub fn insert(&mut self, key: VectorKey) {
        if self.root.key.lanes.is_empty() {
            self.root.key = empty_like(&key);
        }
        insert_cell(&mut self.root, key, self.budget);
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
}

fn empty_like(key: &VectorKey) -> VectorKey {
    VectorKey {
        lanes: key.lanes.iter().map(|_| Lane::empty(false)).collect(),
    }
}

fn insert_cell(cell: &mut Cell, key: VectorKey, budget: usize) {
    if cell.children.is_empty() {
        let duplicate = cell.split_failed && cell.items.first().is_some_and(|item| item == &key);
        cell.items.push(key);
        tighten_incremental(cell);
        if cell.items.len() > budget && !duplicate {
            cell.split_failed = !split(cell, budget);
        }
        return;
    }
    if let Some(child) = cell.children.iter_mut().find(|child| child_covers(child, &key)) {
        insert_cell(child, key, budget);
    } else {
        cell.items.push(key);
        tighten_incremental(cell);
    }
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

/// Intersect the cell key with the item just inserted. Equivalent to folding
/// [`common_prefix`] over every item, without revisiting them.
fn tighten_incremental(cell: &mut Cell) {
    let Some(last) = cell.items.last() else {
        return;
    };
    if cell.items.len() == 1 {
        let mut acc = last.clone();
        acc.lanes.iter_mut().for_each(|lane| lane.closed = false);
        cell.key = acc;
        return;
    }
    if let Some(prefix) = common_prefix(&cell.key, last) {
        cell.key = VectorKey {
            lanes: prefix.lanes,
        };
    }
}

fn tighten(cell: &mut Cell) {
    if cell.items.is_empty() {
        return;
    }
    let mut acc = cell.items[0].clone();
    acc.lanes.iter_mut().for_each(|lane| lane.closed = false);
    for item in cell.items.iter().skip(1) {
        if let Some(prefix) = common_prefix(&acc, item) {
            acc = VectorKey {
                lanes: prefix.lanes,
            };
        }
    }
    cell.key = acc;
}

fn split(cell: &mut Cell, budget: usize) -> bool {
    let Some(lane) = widest_lane(cell) else {
        return false;
    };
    let len = cell.key.lanes[lane].len_bits;
    let mut zeros = Vec::new();
    let mut ones = Vec::new();
    let mut rest = Vec::new();
    for item in cell.items.drain(..) {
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
        cell.items = rest;
        cell.items.extend(zeros);
        cell.items.extend(ones);
        tighten(cell);
        return false;
    }
    cell.items = rest;
    cell.split_failed = false;
    for group in [zeros, ones] {
        let mut child = Cell {
            key: empty_like(&group[0]),
            items: group,
            children: Vec::new(),
            split_failed: false,
        };
        tighten(&mut child);
        if child.items.len() > budget && !split(&mut child, budget) {
            child.split_failed = true;
        }
        cell.children.push(child);
    }
    true
}

fn widest_lane(cell: &Cell) -> Option<usize> {
    let items = &cell.items;
    let lanes = cell.key.lane_count();
    if lanes == 0 {
        return None;
    }
    let mut best: Option<(usize, usize)> = None;
    for lane in 0..lanes {
        let len = cell.key.lanes[lane].len_bits;
        let mut zeros = 0;
        let mut ones = 0;
        for item in items {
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
        out.push((cell.key.clone(), cell.items.clone()));
    }
    for child in &cell.children {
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
            && query.lanes.iter().all(|lane| lane.len_bits <= 64)
            && items
                .iter()
                .all(|item| item.lanes.iter().all(|lane| lane.len_bits <= 64));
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
    if !cell.key.lanes.is_empty() && !prefix_overlap(&cell.key, query) && !cell.items.is_empty() {
        return;
    }
    out.extend(matching_items(&cell.items, query));
    for child in &cell.children {
        if child.key.lanes.is_empty() || prefix_overlap(&child.key, query) {
            collect(child, query, out);
        }
    }
}
